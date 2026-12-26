"""
sesion.py — Una conexión TCP de principio a fin.

Cada cliente que abre una conexión recibe su propia SesionCliente. La sesión
lee los paquetes, decide qué hacer con cada uno, controla el Keep Alive y,
al terminar, registra el motivo y limpia el estado compartido.

Es la única clase que usa todas las demás:
  protocolo      → leer, validar y construir paquetes
  clientes       → registrarse y darse de baja (H1, H8)
  suscripciones  → suscribirse y limpiar al salir (H4)
  enrutador      → entregar los PUBLISH
  motivos        → texto y nivel del log al desconectarse (H13)
"""
import asyncio
import logging

from . import motivos
from . import protocolo as P

log = logging.getLogger("broker")


class SesionCliente:

    PERIODO_GRACIA = 30          # segundos para recibir el CONNECT

    def __init__(self, reader, writer, broker):
        self._reader = reader
        self._writer = writer
        self._broker = broker                    # da acceso a clientes, suscripciones y enrutador
        self.direccion = writer.get_extra_info("peername")
        self.client_id = None                    # None = todavía no hizo CONNECT
        self._timeout = self.PERIODO_GRACIA      # luego: 1,5 × Keep Alive
        self._motivo = "desconocido"

    # ── Estado ───────────────────────────────────────────────────
    @property
    def conectado(self):
        return self.client_id is not None

    @property
    def quien(self):
        """Cómo se nombra a este cliente en el log."""
        return f"'{self.client_id}'" if self.conectado else str(self.direccion)

    # ── Ciclo de vida ────────────────────────────────────────────
    async def ejecutar(self):
        log.info("[+] Cliente conectado desde %s", self.direccion)
        try:
            while True:
                paquete = await P.leer_paquete(self._reader, self.conectado, self._timeout)
                if paquete is None:
                    self._motivo = "cierre_tcp"
                    break
                log.debug("-> Paquete: %s | flags: %s | longitud: %d bytes",
                          paquete.nombre, format(paquete.flags, "04b"), len(paquete.cuerpo))
                if not await self._despachar(paquete):
                    break

        except asyncio.TimeoutError:
            self._motivo = "timeout"
        except P.ErrorProtocolo as e:
            self._motivo = e.motivo
            log.warning("%s: %s", self.quien, e)
            if e.respuesta:
                await self._enviar_sin_fallar(e.respuesta)
        except asyncio.IncompleteReadError:
            self._motivo = "paquete_incompleto"
        except Exception as e:
            self._motivo = "error"
            log.error("[!] Error con %s: %r", self.quien, e)
        finally:
            await self._cerrar()

    async def _despachar(self, paquete):
        """Ejecuta el paquete. Devuelve False si la sesión debe terminar."""
        tipo = paquete.tipo
        if tipo == P.CONNECT:
            await self._manejar_connect(P.parsear_connect(paquete.cuerpo))
        elif tipo == P.SUBSCRIBE:
            await self._manejar_subscribe(P.parsear_subscribe(paquete.cuerpo))
        elif tipo == P.PUBLISH:
            await self._manejar_publish(P.parsear_publish(paquete.cuerpo, paquete.flags))
        elif tipo == P.PINGREQ:
            await self.enviar(P.Paquetes.pingresp())
            log.debug("PINGRESP enviado a %s", self.quien)
        elif tipo == P.DISCONNECT:
            self._motivo = "desconexion_limpia"
            return False
        return True

    # ── Manejadores ──────────────────────────────────────────────
    async def _manejar_connect(self, connect):
        clientes = self._broker.clientes

        client_id = connect.client_id
        if client_id == "":                                         # H8
            client_id = clientes.generar_id()
            log.info("ID vacío → asignado '%s'", client_id)

        desplazada = clientes.registrar(client_id, self)
        self.client_id = client_id
        if desplazada is not None:                                  # H1
            log.warning("'%s' ya conectado — cerrando sesión anterior", client_id)
            self._broker.suscripciones.eliminar_cliente(client_id)  # Clean Session
            desplazada.desplazar()

        self._timeout = connect.keep_alive * 1.5 if connect.keep_alive > 0 else None
        log.debug("Keep Alive: %d s → timeout %s", connect.keep_alive, self._timeout)

        await self.enviar(P.Paquetes.connack(P.CONNACK_ACEPTADO))
        log.debug("CONNACK enviado a %s", self.quien)

    async def _manejar_subscribe(self, subscribe):
        suscripciones = self._broker.suscripciones
        codigos = []
        for filtro, qos in subscribe.filtros:
            codigo = suscripciones.suscribir(self.client_id, filtro)
            codigos.append(codigo)
            if codigo == P.SUBACK_FALLO:                            # H4
                log.warning("%s: suscripción RECHAZADA '%s' (comodines no soportados)", self.quien, filtro)
            else:
                log.info("%s: suscripción '%s' (QoS pedido %d, concedido 0)", self.quien, filtro, qos)

        await self.enviar(P.Paquetes.suback(subscribe.packet_id, codigos))
        log.debug("SUBACK enviado a %s: %s", self.quien, codigos)

    async def _manejar_publish(self, publish):
        log.debug("Topic: '%s' | Payload: %r", publish.topic, publish.payload)
        entregados = await self._broker.enrutador.publicar(publish)
        if entregados:
            log.debug("Reenviado a: %s", entregados)
        else:
            log.debug("Nadie suscrito a '%s'", publish.topic)

    # ── Red ──────────────────────────────────────────────────────
    async def enviar(self, datos):
        """Escribe bytes al cliente. La usan esta sesión y el Enrutador."""
        self._writer.write(datos)
        await self._writer.drain()

    async def _enviar_sin_fallar(self, datos):
        """Envía una última respuesta antes de cerrar; si falla, no importa."""
        try:
            await self.enviar(datos)
        except Exception:
            pass

    def desplazar(self):
        """Otra conexión tomó este Client ID: se cierra el socket.  (H1)

        La lectura pendiente de esta sesión termina, y su _cerrar() detecta
        que ya no es la dueña del ID.
        """
        self._writer.close()

    # ── Cierre ───────────────────────────────────────────────────
    async def _cerrar(self):
        clientes = self._broker.clientes

        if self.conectado and not clientes.es_actual(self.client_id, self):
            self._motivo = "reemplazado"
        if self._motivo == "timeout" and not self.conectado:
            self._motivo = "sin_connect"

        nivel = logging.WARNING if motivos.es_anomalo(self._motivo) else logging.INFO
        log.log(nivel, "[-] Desconectado: %s | Motivo: %s",
                self.direccion, motivos.describir(self._motivo, self.quien, self._timeout))

        if self.conectado and clientes.eliminar_si_es(self.client_id, self):   # H1
            quitadas = self._broker.suscripciones.eliminar_cliente(self.client_id)
            log.debug("'%s' eliminado (%d suscripciones)", self.client_id, quitadas)
        log.debug("Clientes activos: %s", clientes.ids())

        self._writer.close()
        try:
            await self._writer.wait_closed()
        except Exception:
            pass