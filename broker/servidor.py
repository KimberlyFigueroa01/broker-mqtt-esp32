"""
servidor.py — El broker.

Crea las piezas compartidas (UNA sola vez) y, por cada conexión TCP que
llega, crea una SesionCliente que la atiende de principio a fin.

    Broker
    ├── clientes       RegistroClientes   ┐
    ├── suscripciones  Suscripciones      ├─ compartidas por todas las sesiones
    ├── enrutador      Enrutador          ┘
    └── una SesionCliente por conexión
"""
import asyncio
import logging

from .clientes import RegistroClientes
from .enrutador import Enrutador
from .sesion import SesionCliente
from .suscripciones import Suscripciones

log = logging.getLogger("broker")


class Broker:

    def __init__(self):
        self.clientes = RegistroClientes()
        self.suscripciones = Suscripciones()
        self.enrutador = Enrutador(self.clientes, self.suscripciones)
        self._servidor = None

    @property
    def direccion(self):
        """(host, puerto) donde escucha, o None si no ha iniciado."""
        if self._servidor is None:
            return None
        return self._servidor.sockets[0].getsockname()[:2]

    async def iniciar(self, host="0.0.0.0", puerto=1883):
        """Abre el puerto y empieza a aceptar conexiones (no bloquea)."""
        self._servidor = await asyncio.start_server(self._nueva_conexion, host, puerto)
        log.info("[*] Broker iniciado en %s", self.direccion)

    async def ejecutar(self, host="0.0.0.0", puerto=1883):
        """Inicia el broker y lo mantiene funcionando hasta que se detenga."""
        await self.iniciar(host, puerto)
        log.debug("[*] Esperando conexiones...")
        async with self._servidor:
            await self._servidor.serve_forever()

    def detener(self):
        """Deja de aceptar conexiones nuevas."""
        if self._servidor is not None:
            self._servidor.close()

    async def _nueva_conexion(self, reader, writer):
        """asyncio la llama una vez por cada conexión TCP aceptada."""
        await SesionCliente(reader, writer, self).ejecutar()