import asyncio
import sys

sys.path.insert(0, ".")
from broker.clientes import RegistroClientes
from broker.enrutador import Enrutador
from broker.protocolo import Paquetes, Publish
from broker.suscripciones import Suscripciones

resultados = []

def revisar(nombre, condicion):
    resultados.append(condicion)
    print(f"{'OK ' if condicion else 'MAL'} {nombre}")


class SesionFalsa:
    """Imita a SesionCliente: solo guarda lo que le envían."""
    def __init__(self):
        self.recibidos = []

    async def enviar(self, datos):
        self.recibidos.append(datos)


class SesionRota(SesionFalsa):
    """Una sesión cuyo cliente se cayó: enviar falla."""
    async def enviar(self, datos):
        raise ConnectionResetError("el cliente cerró la conexión")


async def main():
    clientes, subs = RegistroClientes(), Suscripciones()
    enrutador = Enrutador(clientes, subs)

    eco, sub1, otro, pub = SesionFalsa(), SesionFalsa(), SesionFalsa(), SesionFalsa()
    for cid, sesion in (("eco", eco), ("sub1", sub1), ("otro", otro), ("pub", pub)):
        clientes.registrar(cid, sesion)
    subs.suscribir("eco", "sala1/dht11")
    subs.suscribir("sub1", "sala1/dht11")
    subs.suscribir("otro", "sala2/luz")

    mensaje = Publish("sala1/dht11", b"25.3")
    esperado = Paquetes.publish("sala1/dht11", b"25.3")

    # Entrega normal
    entregados = await enrutador.publicar(mensaje)
    revisar("Entrega a los 2 suscriptores",            sorted(entregados) == ["eco", "sub1"])
    revisar("Reciben los bytes exactos del PUBLISH",    eco.recibidos == [esperado] and sub1.recibidos == [esperado])
    revisar("H2: el paquete se construye una sola vez", eco.recibidos[0] is sub1.recibidos[0])
    revisar("Quien no está suscrito no recibe",         otro.recibidos == [])
    revisar("El publicador no recibe (no está suscrito)", pub.recibidos == [])

    # Sin suscriptores
    revisar("Tópico sin suscriptores → []",            await enrutador.publicar(Publish("nadie", b"x")) == [])

    # H2: Remaining Length de 2 bytes (2 + 11 de tópico + 187 de payload = 200)
    await enrutador.publicar(Publish("sala1/dht11", b"x" * 187))
    revisar("Remaining Length 200 → C8 01",             eco.recibidos[-1][1:3] == b"\xc8\x01")

    # Suscrito pero ya desconectado del registro
    clientes.eliminar_si_es("sub1", sub1)
    revisar("Suscriptor desconectado se salta sin error", await enrutador.publicar(mensaje) == ["eco"])

    # Un suscriptor que falla no impide entregar a los demás
    rota = SesionRota()
    clientes.registrar("rota", rota)
    subs.suscribir("rota", "sala1/dht11")
    revisar("Una sesión rota no corta la entrega",      await enrutador.publicar(mensaje) == ["eco"])

    # MQTT 3.1.1: si el publicador está suscrito, también recibe su propio mensaje
    subs.suscribir("pub", "sala1/dht11")
    revisar("Publicador suscrito recibe su propio mensaje", "pub" in await enrutador.publicar(mensaje))

    print(f"\n{sum(resultados)} de {len(resultados)} pruebas OK")

asyncio.run(main())