"""Prueba de la clase Broker: arranque, piezas compartidas y flujo completo."""
import asyncio
import sys

sys.path.insert(0, ".")
from broker.servidor import Broker

resultados = []

def revisar(nombre, condicion):
    resultados.append(condicion)
    print(f"{'OK ' if condicion else 'MAL'} {nombre}")

def cadena(t):
    b = t.encode()
    return len(b).to_bytes(2, "big") + b

def connect(cid):
    cuerpo = cadena("MQTT") + b"\x04\x02\x00\x3c" + cadena(cid)
    return b"\x10" + bytes([len(cuerpo)]) + cuerpo

def subscribe(topic):
    cuerpo = b"\x00\x01" + cadena(topic) + b"\x00"
    return b"\x82" + bytes([len(cuerpo)]) + cuerpo

def publish(topic, payload):
    cuerpo = cadena(topic) + payload
    return b"\x30" + bytes([len(cuerpo)]) + cuerpo

async def leer(r, n, t=1.0):
    try:
        return await asyncio.wait_for(r.read(n), t)
    except asyncio.TimeoutError:
        return None

async def main():
    # Arranque en un puerto libre (0 = que el sistema operativo elija uno)
    broker = Broker()
    revisar("Antes de iniciar no tiene dirección", broker.direccion is None)
    await broker.iniciar("127.0.0.1", 0)
    host, puerto = broker.direccion
    revisar(f"Escucha en 127.0.0.1:{puerto}", host == "127.0.0.1" and puerto > 0)

    # Las piezas compartidas son las mismas en todas partes
    revisar("El Enrutador usa el MISMO registro del broker",
            broker.enrutador._clientes is broker.clientes)
    revisar("El Enrutador usa las MISMAS suscripciones del broker",
            broker.enrutador._suscripciones is broker.suscripciones)

    # Flujo completo: suscriptor y publicador, cada uno con su propia sesión
    rs, ws = await asyncio.open_connection(host, puerto)
    ws.write(connect("esp32_eco") + subscribe("sala1/dht11")); await ws.drain()
    revisar("CONNACK al suscriptor", await leer(rs, 4) == bytes.fromhex("20020000"))
    revisar("SUBACK al suscriptor",  await leer(rs, 5) == bytes.fromhex("9003000100"))

    rp, wp = await asyncio.open_connection(host, puerto)
    wp.write(connect("esp32_pub")); await wp.drain(); await leer(rp, 4)
    revisar("Dos clientes en el registro compartido",
            sorted(broker.clientes.ids()) == ["esp32_eco", "esp32_pub"])
    revisar("La suscripción está en el índice compartido",
            broker.suscripciones.suscriptores("sala1/dht11") == ["esp32_eco"])

    wp.write(publish("sala1/dht11", b'{"t":25.3,"h":61}')); await wp.drain()
    esperado = publish("sala1/dht11", b'{"t":25.3,"h":61}')
    revisar("El suscriptor recibe el PUBLISH exacto", await leer(rs, len(esperado)) == esperado)

    # Sin variables globales: dos brokers no comparten nada
    otro = Broker()
    revisar("Un segundo Broker empieza vacío", len(otro.clientes) == 0)
    revisar("…y no ve los clientes del primero", "esp32_eco" not in otro.clientes)

    # Detener: deja de aceptar conexiones nuevas
    broker.detener()
    await asyncio.sleep(0.1)
    try:
        await asyncio.wait_for(asyncio.open_connection(host, puerto), 1)
        acepta = True
    except (ConnectionRefusedError, OSError, asyncio.TimeoutError):
        acepta = False
    revisar("Después de detener, no acepta conexiones nuevas", not acepta)

    for w in (ws, wp):
        w.close()
    print(f"\n{sum(resultados)} de {len(resultados)} pruebas OK")

asyncio.run(main())