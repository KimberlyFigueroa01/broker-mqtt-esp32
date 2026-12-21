import socket, sys, time

HOST = sys.argv[1] if len(sys.argv) > 1 else "192.168.40.16"
N = 2000

def rl(n):                                   # Remaining Length (1-4 bytes)
    out = bytearray()
    while True:
        b, n = n % 128, n // 128
        out.append(b | 0x80 if n else b)
        if not n:
            return bytes(out)

def connect(cid):
    body = b"\x00\x04MQTT\x04\x02\x00\x3c" + len(cid).to_bytes(2, "big") + cid
    return b"\x10" + rl(len(body)) + body

def subscribe(topic):
    body = b"\x00\x01" + len(topic).to_bytes(2, "big") + topic + b"\x00"
    return b"\x82" + rl(len(body)) + body

def publish(topic, payload):
    body = len(topic).to_bytes(2, "big") + topic + payload
    return b"\x30" + rl(len(body)) + body

sub = socket.create_connection((HOST, 1883)); sub.sendall(connect(b"med_sub")); sub.recv(4)
sub.sendall(subscribe(b"medicion")); sub.recv(5)
pub = socket.create_connection((HOST, 1883)); pub.sendall(connect(b"med_pub")); pub.recv(4)

paquete = publish(b"medicion", b"x" * 50)    # el broker reenvía un paquete idéntico
esperado = len(paquete) * N

t0 = time.perf_counter()
for _ in range(N):
    pub.sendall(paquete)
recibido = 0
while recibido < esperado:
    recibido += len(sub.recv(65536))
dt = time.perf_counter() - t0

print(f"{N} mensajes en {dt:.3f} s → {N / dt:.0f} msg/s")
for s in (pub, sub):
    s.sendall(b"\xe0\x00"); s.close()