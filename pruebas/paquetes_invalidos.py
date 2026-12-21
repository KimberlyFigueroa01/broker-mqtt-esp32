import socket, sys

HOST = sys.argv[1] if len(sys.argv) > 1 else "192.168.40.16"
CONNECT = b"\x10\x14\x00\x04MQTT\x04\x02\x00\x3c\x00\x08prueba_p"

def pub(flags, topic=b"prueba", extra=b""):
    body = len(topic).to_bytes(2, "big") + topic + extra + b"hi"
    return bytes([0x30 | flags, len(body)]) + body

def sub(flags=0x2, pid=b"\x00\x01", filtros=((b"prueba", 0),)):
    body = pid + b"".join(len(t).to_bytes(2, "big") + t + bytes([q]) for t, q in filtros)
    return bytes([0x80 | flags, len(body)]) + body

casos = [
    ("Control: PINGREQ válido",          b"\xc0\x00"),
    ("H9  SUBSCRIBE con flags 0000",     sub(flags=0x0)),
    ("H9  SUBSCRIBE sin filtros",        sub(filtros=())),
    ("H9  SUBSCRIBE Packet ID 0",        sub(pid=b"\x00\x00")),
    ("H9  SUBSCRIBE QoS pedido 3",       sub(filtros=((b"prueba", 3),))),
    ("H9  SUBSCRIBE filtro vacío",       sub(filtros=((b"", 0),))),
    ("H9  PINGREQ con flags 0001",       b"\xc1\x00"),
    ("H10 PUBLISH QoS 3",                pub(0x6, extra=b"\x00\x01")),
    ("H10 PUBLISH DUP=1 con QoS 0",      pub(0x8)),
    ("H10 PUBLISH tópico con '+'",       pub(0x0, topic=b"sala1/+")),
    ("H10 PUBLISH QoS 1",                pub(0x2, extra=b"\x00\x01")),
    ("H10 PUBLISH RETAIN=1",             pub(0x1)),
    ("H11 UNSUBSCRIBE",                  b"\xa2\x0a\x00\x01\x00\x06prueba"),
    ("H11 CONNACK enviado por cliente",  b"\x20\x02\x00\x00"),
    ("H11 Tipo reservado 15",            b"\xf0\x00"),
]

for nombre, paquete in casos:
    s = socket.create_connection((HOST, 1883)); s.settimeout(2)
    s.sendall(CONNECT); s.recv(4)
    s.sendall(paquete)
    try:
        r = s.recv(100)
        res = "CERRADA ✓" if r == b"" else f"respondió {r.hex()}"
    except socket.timeout:
        res = "sigue abierta ✗"
    print(f"{nombre:<36} → {res}")
    s.close()