import asyncio
import sys

sys.path.insert(0, ".")                      # para importar el paquete broker/
from broker import protocolo as P

resultados = []

def revisar(nombre, condicion):
    resultados.append(condicion)
    print(f"{'OK ' if condicion else 'MAL'} {nombre}")

async def leer(datos, conectado=True):
    r = asyncio.StreamReader()
    r.feed_data(datos)
    r.feed_eof()                             # simula que el cliente cerró al final
    return await P.leer_paquete(r, conectado, timeout=1)

async def motivo_de(datos, conectado=True):
    try:
        await leer(datos, conectado)
        return None
    except P.ErrorProtocolo as e:
        return e.motivo
    except asyncio.IncompleteReadError:
        return "incompleto"

async def main():
    # Remaining Length, ida y vuelta
    for n in (0, 127, 128, 200, 16_383, 16_384, 268_435_455):
        r = asyncio.StreamReader(); r.feed_data(P.codificar_longitud(n)); r.feed_eof()
        revisar(f"longitud {n} ida y vuelta", await P.leer_longitud(r) == n)

    # Paquetes válidos
    p = await leer(b"\xc0\x00")
    revisar("PINGREQ → Paquete(12, 0, b'')", p == P.Paquete(12, 0, b"") and p.nombre == "PINGREQ")
    revisar("Cliente cerró → None", await leer(b"") is None)

    # Las 4 reglas del encabezado
    revisar("H3  PUBLISH antes de CONNECT",  await motivo_de(b"\x30\x00", conectado=False) == "violacion_protocolo")
    revisar("H7  CONNECT repetido",          await motivo_de(b"\x10\x00") == "connect_repetido")
    revisar("H11 UNSUBSCRIBE",               await motivo_de(b"\xa2\x00") == "tipo_no_soportado")
    revisar("H11 CONNACK desde cliente",     await motivo_de(b"\x20\x00") == "tipo_invalido")
    revisar("H9  SUBSCRIBE con flags 0000",  await motivo_de(b"\x80\x00") == "flags_invalidos")
    revisar("H9  PINGREQ con flags 0001",    await motivo_de(b"\xc1\x00") == "flags_invalidos")

    # Longitud y cuerpo
    revisar("Remaining Length de 5 bytes",   await motivo_de(b"\xc0\xff\xff\xff\xff\x01") == "paquete_malformado")
    revisar("Cuerpo cortado a la mitad",     await motivo_de(b"\x30\x0a\x00\x06pru") == "incompleto")

    print(f"\n{sum(resultados)} de {len(resultados)} pruebas OK")

asyncio.run(main())