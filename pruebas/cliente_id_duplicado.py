import socket
import sys

HOST = sys.argv[1] if len(sys.argv) > 1 else "192.168.40.16"
BROKER = (HOST, 1883)
CLIENT_ID = b"cliente1"
TOPIC = b"prueba"

s = socket.create_connection(BROKER)

# CONNECT: "MQTT", nivel 4, Clean Session, Keep Alive 60 s
var_header = b"\x00\x04MQTT\x04\x02\x00\x3c"
payload = len(CLIENT_ID).to_bytes(2, "big") + CLIENT_ID
cuerpo = var_header + payload
s.sendall(bytes([0x10, len(cuerpo)]) + cuerpo)
print("CONNACK:", s.recv(4).hex())          # esperado: 20020000

# SUBSCRIBE: Packet ID 1, tópico "prueba", QoS 0
cuerpo = b"\x00\x01" + len(TOPIC).to_bytes(2, "big") + TOPIC + b"\x00"
s.sendall(bytes([0x82, len(cuerpo)]) + cuerpo)
print("SUBACK:", s.recv(5).hex())           # esperado: 9003000100

print("Cliente A conectado como 'cliente1'. Esperando a que lo reemplacen...")
print("Recibido:", s.recv(100))             # b'' = el broker cerró la conexión de A