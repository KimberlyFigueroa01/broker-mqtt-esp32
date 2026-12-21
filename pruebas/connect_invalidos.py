import socket, sys

HOST = sys.argv[1] if len(sys.argv) > 1 else "192.168.40.16"

def connect(nombre=b"MQTT", nivel=4, flags=0x02, cid=b"prueba_c"):
    vh = len(nombre).to_bytes(2, "big") + nombre + bytes([nivel, flags]) + b"\x00\x3c"
    body = vh + len(cid).to_bytes(2, "big") + cid
    return b"\x10" + bytes([len(body)]) + body

def probar(nombre, datos):
    s = socket.create_connection((HOST, 1883))
    s.settimeout(3)
    s.sendall(datos)
    try:
        r = s.recv(100)
    except socket.timeout:
        r = "sin respuesta (conexión abierta)"
    print(f"{nombre:<38} → {r!r}")
    s.close()

probar("1. Nombre 'MQIsdp' (MQTT 3.1)",    connect(nombre=b"MQIsdp", nivel=3))
probar("2. Nivel 5 (MQTT 5)",              connect(nivel=5))
probar("3. Bit reservado = 1",             connect(flags=0x03))
probar("4. CONNECT de 5 bytes (truncado)", b"\x10\x05\x00\x04MQT")
probar("5. Dos CONNECT seguidos",          connect() + connect())