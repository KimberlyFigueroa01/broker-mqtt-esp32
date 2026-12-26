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

# ── Parte 2 · Lectura del cuerpo ──────────────────────────────────
def error_de(funcion, *args):
    try:
        funcion(*args)
        return None, None
    except P.ErrorProtocolo as e:
        return e.motivo, e.respuesta

def cadena(texto):
    b = texto.encode("utf-8") if isinstance(texto, str) else texto
    return len(b).to_bytes(2, "big") + b

def connect(cid="esp32", nivel=4, flags=0x02, nombre=b"MQTT", ka=60):
    return cadena(nombre) + bytes([nivel, flags]) + ka.to_bytes(2, "big") + cadena(cid)

def subscribe(pid=b"\x00\x01", filtros=(("prueba", 0),)):
    return pid + b"".join(cadena(f) + bytes([q]) for f, q in filtros)

def publish(topic="sala1/dht11", payload=b"25.3"):
    return cadena(topic) + payload

def parte2():
    # CONNECT
    revisar("CONNECT válido", P.parsear_connect(connect()) == P.Connect("esp32", True, 60))
    revisar("CONNECT ID vacío + Clean Session 1 → ''", P.parsear_connect(connect(cid="")).client_id == "")
    revisar("CONNECT ID vacío + Clean Session 0 → CONNACK 0x02",
            error_de(P.parsear_connect, connect(cid="", flags=0x00)) == ("id_rechazado", b"\x20\x02\x00\x02"))
    revisar("CONNECT nivel 5 → CONNACK 0x01",
            error_de(P.parsear_connect, connect(nivel=5)) == ("nivel_no_soportado", b"\x20\x02\x00\x01"))
    revisar("CONNECT 'MQIsdp'", error_de(P.parsear_connect, connect(nombre=b"MQIsdp", nivel=3))[0] == "nombre_protocolo_invalido")
    revisar("CONNECT bit reservado", error_de(P.parsear_connect, connect(flags=0x03))[0] == "flags_reservados")
    revisar("CONNECT truncado", error_de(P.parsear_connect, b"\x00\x04MQT")[0] == "paquete_malformado")
    revisar("CONNECT Client ID cortado", error_de(P.parsear_connect, connect()[:-2])[0] == "paquete_malformado")
    revisar("CONNECT Client ID no UTF-8", error_de(P.parsear_connect, connect(cid=b"\xff\xfe"))[0] == "paquete_malformado")

    # SUBSCRIBE
    s = P.parsear_subscribe(subscribe(filtros=(("prueba", 0), ("sala1/#", 1))))
    revisar("SUBSCRIBE con 2 filtros (el comodín pasa)", s == P.Subscribe(b"\x00\x01", (("prueba", 0), ("sala1/#", 1))))
    for nombre, cuerpo in [
        ("SUBSCRIBE Packet ID 0",     subscribe(pid=b"\x00\x00")),
        ("SUBSCRIBE sin filtros",     subscribe(filtros=())),
        ("SUBSCRIBE filtro vacío",    subscribe(filtros=(("", 0),))),
        ("SUBSCRIBE QoS pedido 3",    subscribe(filtros=(("prueba", 3),))),
        ("SUBSCRIBE sin byte de QoS", subscribe()[:-1]),
    ]:
        revisar(nombre, error_de(P.parsear_subscribe, cuerpo)[0] == "paquete_malformado")

    # PUBLISH
    revisar("PUBLISH válido", P.parsear_publish(publish(), 0) == P.Publish("sala1/dht11", b"25.3"))
    revisar("PUBLISH con payload vacío", P.parsear_publish(publish(payload=b""), 0).payload == b"")
    for nombre, cuerpo, flags, motivo in [
        ("PUBLISH QoS 3",           publish(),                0b0110, "paquete_malformado"),
        ("PUBLISH DUP=1 con QoS 0", publish(),                0b1000, "paquete_malformado"),
        ("PUBLISH tópico con '+'",  publish(topic="sala1/+"), 0,      "paquete_malformado"),
        ("PUBLISH tópico vacío",    publish(topic=""),        0,      "paquete_malformado"),
        ("PUBLISH QoS 1",           publish(),                0b0010, "qos_no_soportado"),
        ("PUBLISH RETAIN=1",        publish(),                0b0001, "retain_no_soportado"),
    ]:
        revisar(nombre, error_de(P.parsear_publish, cuerpo, flags)[0] == motivo)

# ── Parte 3 · Construcción de paquetes ────────────────────────────
async def parte3():
    revisar("PINGRESP = d000", P.Paquetes.pingresp().hex() == "d000")
    revisar("CONNACK aceptado = 20020000", P.Paquetes.connack(P.CONNACK_ACEPTADO).hex() == "20020000")
    revisar("SUBACK [0x00, 0x80] = 900400010080",
            P.Paquetes.suback(b"\x00\x01", [P.SUBACK_QOS0, P.SUBACK_FALLO]).hex() == "900400010080")
    revisar("PUBLISH 'prueba'/'hi' = 300a00067072756562616869",
            P.Paquetes.publish("prueba", b"hi").hex() == "300a00067072756562616869")

    # Ida y vuelta: lo que construye el broker, ¿lo entiende su propio lector?
    for n in (0, 100, 200, 20_000):
        datos = P.Paquetes.publish("sala1/dht11", b"x" * n)
        r = asyncio.StreamReader(); r.feed_data(datos); r.feed_eof()
        paquete = await P.leer_paquete(r, conectado=True, timeout=1)
        pub = P.parsear_publish(paquete.cuerpo, paquete.flags)
        revisar(f"PUBLISH ida y vuelta con {n} bytes", pub == P.Publish("sala1/dht11", b"x" * n))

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

    parte2()
    await parte3()
    print(f"\n{sum(resultados)} de {len(resultados)} pruebas OK")

asyncio.run(main())