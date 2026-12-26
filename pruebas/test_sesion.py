"""Prueba de integración: SesionCliente con red real (localhost), sin servidor.py."""
import asyncio
import logging
import sys
from types import SimpleNamespace

sys.path.insert(0, ".")
from broker.clientes import RegistroClientes
from broker.enrutador import Enrutador
from broker.sesion import SesionCliente
from broker.suscripciones import Suscripciones

PUERTO = 18850
resultados = []

def revisar(nombre, condicion, detalle=""):
    resultados.append(condicion)
    print(f"{'OK ' if condicion else 'MAL'} {nombre} {detalle if not condicion else ''}")

# ── Captura de logs: para comprobar los motivos ─────────────────────
class Captura(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lineas = []
    def emit(self, registro):
        self.lineas.append((registro.levelname, registro.getMessage()))

captura = Captura()
logging.getLogger("broker").addHandler(captura)
logging.getLogger("broker").setLevel(logging.DEBUG)

def motivos_logueados():
    return [(nivel, m.split("Motivo: ", 1)[1]) for nivel, m in captura.lineas if "Motivo: " in m]

# ── Bytes de cliente ────────────────────────────────────────────────
def rl(n):
    out = bytearray()
    while True:
        b, n = n % 128, n // 128
        out.append(b | 0x80 if n else b)
        if not n:
            return bytes(out)

def cadena(t):
    b = t.encode()
    return len(b).to_bytes(2, "big") + b

def connect(cid, ka=60, clean=True):
    cuerpo = cadena("MQTT") + bytes([4, 0x02 if clean else 0]) + ka.to_bytes(2, "big") + cadena(cid)
    return b"\x10" + rl(len(cuerpo)) + cuerpo

def subscribe(*filtros):
    cuerpo = b"\x00\x01" + b"".join(cadena(f) + b"\x00" for f in filtros)
    return b"\x82" + rl(len(cuerpo)) + cuerpo

def publish(topic, payload):
    cuerpo = cadena(topic) + payload
    return b"\x30" + rl(len(cuerpo)) + cuerpo

async def abrir():
    return await asyncio.open_connection("127.0.0.1", PUERTO)

async def leer(r, n, t=1.0):
    try:
        return await asyncio.wait_for(r.read(n), t)
    except asyncio.TimeoutError:
        return None

async def leer_publish(r, t=1.0):
    try:
        await asyncio.wait_for(r.readexactly(1), t)
        L, m = 0, 1
        while True:
            b = (await r.readexactly(1))[0]
            L += (b & 0x7F) * m
            if not b & 0x80:
                break
            m *= 128
        cuerpo = await r.readexactly(L)
        tl = int.from_bytes(cuerpo[:2], "big")
        return cuerpo[2:2 + tl].decode(), cuerpo[2 + tl:]
    except Exception:
        return None

async def cliente(cid, *filtros):
    r, w = await abrir()
    w.write(connect(cid)); await w.drain(); await leer(r, 4)
    if filtros:
        w.write(subscribe(*filtros)); await w.drain(); await leer(r, 5 + len(filtros))
    return r, w

# ── Pruebas ─────────────────────────────────────────────────────────
async def main():
    broker = SimpleNamespace(clientes=RegistroClientes(), suscripciones=Suscripciones())
    broker.enrutador = Enrutador(broker.clientes, broker.suscripciones)
    servidor = await asyncio.start_server(
        lambda r, w: SesionCliente(r, w, broker).ejecutar(), "127.0.0.1", PUERTO)

    # CONNECT / CONNACK
    r, w = await abrir()
    w.write(connect("esp32")); await w.drain()
    revisar("CONNECT → CONNACK 20020000", (await leer(r, 4)) == bytes.fromhex("20020000"))
    w.write(b"\xc0\x00"); await w.drain()
    revisar("PINGREQ → PINGRESP d000", (await leer(r, 2)) == b"\xd0\x00")
    w.write(b"\xe0\x00"); await w.drain(); await asyncio.sleep(0.2)
    revisar("DISCONNECT → borrado del registro", "esp32" not in broker.clientes)

    # PUBLISH y H2
    rs, ws = await cliente("sub", "prueba")
    rp, wp = await cliente("pub")
    for n in (2, 200, 20000):
        wp.write(publish("prueba", b"x" * n)); await wp.drain()
        revisar(f"H2 PUBLISH de {n} bytes llega completo", (await leer_publish(rs)) == ("prueba", b"x" * n))

    # H4 comodines
    rc, wc = await abrir()
    wc.write(connect("c4") + subscribe("prueba", "sala1/#")); await wc.drain(); await leer(rc, 4)
    revisar("H4 SUBACK [prueba, sala1/#] = 900400010080", (await leer(rc, 6)) == bytes.fromhex("900400010080"))
    revisar("H4 el comodín no se guarda", broker.suscripciones.filtros_de("c4") == ["prueba"])

    # H1 Client ID duplicado
    ra, wa = await cliente("mismo", "prueba")
    rb, wb = await cliente("mismo", "prueba")
    revisar("H1 A expulsada", (await leer(ra, 10)) == b"")
    await asyncio.sleep(0.2)
    revisar("H1 'mismo' sigue registrado (es B)", "mismo" in broker.clientes)
    wp.write(publish("prueba", b"hola")); await wp.drain()
    revisar("H1 B recibe el mensaje", (await leer_publish(rb)) == ("prueba", b"hola"))

    # H8 ID vacío
    re_, we = await abrir()
    we.write(connect("")); await we.drain()
    revisar("H8 ID vacío → CONNACK 00", (await leer(re_, 4)) == bytes.fromhex("20020000"))
    revisar("H8 se asigna auto-…", any(c.startswith("auto-") for c in broker.clientes.ids()))
    we.write(b"\xe0\x00"); await we.drain(); await asyncio.sleep(0.2)
    revisar("H8 sin fantasma al salir", not any(c.startswith("auto-") or c == "" for c in broker.clientes.ids()))
    re_, we = await abrir()
    we.write(connect("", clean=False)); await we.drain()
    revisar("H8 ID vacío + Clean Session 0 → CONNACK 02 y cierre",
            (await leer(re_, 4)) == bytes.fromhex("20020002") and (await leer(re_, 10)) == b"")

    # Violaciones del protocolo: el broker debe cerrar
    casos = [
        ("H3 PUBLISH sin CONNECT",      None,  publish("prueba", b"hi")),
        ("H6 nivel 5 → CONNACK 01",     None,  connect("x")[:8] + b"\x05" + connect("x")[9:]),
        ("H7 CONNECT repetido",         "h7",  connect("h7")),
        ("H9 SUBSCRIBE flags 0000",     "h9",  b"\x80" + subscribe("prueba")[1:]),
        ("H10 PUBLISH QoS 1",           "h10", b"\x32\x0a\x00\x06prueba\x00\x01"),
        ("H11 UNSUBSCRIBE",             "h11", b"\xa2\x0a\x00\x01\x00\x06prueba"),
    ]
    for nombre, cid, datos in casos:
        rx, wx = await abrir()
        if cid:
            wx.write(connect(cid)); await wx.drain(); await leer(rx, 4)
        wx.write(datos); await wx.drain()
        respuesta = await leer(rx, 10)
        if nombre.startswith("H6"):
            revisar(nombre, respuesta == bytes.fromhex("20020001") and (await leer(rx, 10)) == b"")
        else:
            revisar(nombre, respuesta == b"")

    # Keep Alive
    rk, wk = await abrir()
    wk.write(connect("ka", ka=1)); await wk.drain(); await leer(rk, 4)
    t0 = asyncio.get_running_loop().time()
    fin = await leer(rk, 10, 3)
    dt = asyncio.get_running_loop().time() - t0
    revisar("Keep Alive 1 s: cierre a ~1,5 s", fin == b"" and 1.3 < dt < 2.0, f"({dt:.2f} s)")

    # Paquete incompleto
    ri, wi = await cliente("inc")
    wi.write(b"\x30\x20\x00\x06prueba"); await wi.drain(); wi.close()
    await asyncio.sleep(0.2)
    revisar("Paquete incompleto: cliente eliminado", "inc" not in broker.clientes)

    # Motivos en el log (H13)
    esperados = {
        "'esp32' envió DISCONNECT": "INFO",
        "'mismo' fue desplazado por otra conexión con el mismo Client ID": "WARNING",
        "envió un paquete antes de CONNECT": "WARNING",
        "pidió una versión distinta de MQTT 3.1.1": "WARNING",
        "'h7' envió un segundo CONNECT en la misma conexión": "WARNING",
        "'ka' superó el Keep Alive (1.5s sin actividad)": "INFO",
        "'inc' cerró el socket a mitad de un paquete": "WARNING",
    }
    registrados = motivos_logueados()
    for texto, nivel in esperados.items():
        revisar(f"H13 log: …{texto[-38:]} ({nivel})",
                any(texto in m and n == nivel for n, m in registrados))

    servidor.close()
    print(f"\n{sum(resultados)} de {len(resultados)} pruebas OK")

asyncio.run(main())