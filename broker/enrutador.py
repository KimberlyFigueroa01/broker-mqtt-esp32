"""
enrutador.py — Entrega de mensajes PUBLISH.

Cuando llega un PUBLISH, el enrutador averigua quién está suscrito a su
tópico, construye el paquete UNA sola vez y lo envía a cada suscriptor.

Usa tres piezas que ya existen:
  Suscripciones     → ¿quién quiere este tópico?
  RegistroClientes  → ¿qué sesión tiene cada uno de esos clientes?
  Paquetes.publish  → los bytes que se envían
"""
import logging

from .protocolo import Paquetes

log = logging.getLogger("broker")


class Enrutador:

    def __init__(self, clientes, suscripciones):
        self._clientes = clientes
        self._suscripciones = suscripciones

    async def publicar(self, publish):
        """Entrega `publish` a todos los suscriptores de su tópico.

        Devuelve la lista de Client IDs a los que se entregó.
        """
        destinos = self._suscripciones.suscriptores(publish.topic)
        if not destinos:
            return []

        paquete = Paquetes.publish(publish.topic, publish.payload)   # una sola vez (H2)

        entregados = []
        for client_id in destinos:
            sesion = self._clientes.obtener(client_id)
            if sesion is None:
                continue                    # se desconectó mientras se enviaba a otros
            try:
                await sesion.enviar(paquete)
                entregados.append(client_id)
            except Exception as e:
                log.warning("Error reenviando a '%s': %s", client_id, e)
        return entregados