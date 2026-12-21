import socket

s = socket.create_connection(("192.168.40.16", 1883))
# PUBLISH QoS 0 sin CONNECT previo
# 0x30 = PUBLISH | 0x0A = Remaining Length 10 | 00 06 "prueba" = tópico | "hi" = payload
s.sendall(bytes([0x30, 0x0A, 0x00, 0x06]) + b"prueba" + b"hi")
print("Respuesta del broker:", s.recv(10))   # b'' = el broker cerró la conexión
s.close()