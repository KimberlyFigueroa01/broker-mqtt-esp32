"""Prueba de __main__.py: argumentos, arranque real con `python -m broker` y errores."""
import socket
import subprocess
import sys
import time

sys.path.insert(0, ".")
from broker.__main__ import leer_argumentos

resultados = []

def revisar(nombre, condicion, detalle=""):
    resultados.append(condicion)
    print(f"{'OK ' if condicion else 'MAL'} {nombre} {detalle if not condicion else ''}")

def puerto_libre():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]

def arrancar(*args):
    return subprocess.Popen([sys.executable, "-m", "broker", *args],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

# 1. Argumentos (sin arrancar nada)
a = leer_argumentos([])
revisar("Valores por defecto: 0.0.0.0:1883, INFO", (a.host, a.port, a.log) == ("0.0.0.0", 1883, "INFO"))
a = leer_argumentos(["--host", "127.0.0.1", "--port", "1884", "--log", "WARNING"])
revisar("Argumentos explícitos", (a.host, a.port, a.log) == ("127.0.0.1", 1884, "WARNING"))

# 2. --help y argumento inválido
r = subprocess.run([sys.executable, "-m", "broker", "--help"], capture_output=True, text=True)
revisar("--help muestra la ayuda", r.returncode == 0 and "--log" in r.stdout)
r = subprocess.run([sys.executable, "-m", "broker", "--log", "TODO"], capture_output=True, text=True)
revisar("--log inválido → error de argparse (código 2)", r.returncode == 2 and "invalid choice" in r.stderr)

# 3. Arranque real y conexión de un cliente
puerto = puerto_libre()
broker = arrancar("--host", "127.0.0.1", "--port", str(puerto), "--log", "INFO")
time.sleep(1)
cliente = socket.create_connection(("127.0.0.1", puerto))
cliente.sendall(b"\x10\x11\x00\x04MQTT\x04\x02\x00\x3c\x00\x05esp32")
revisar("python -m broker responde CONNACK", cliente.recv(4) == bytes.fromhex("20020000"))
cliente.sendall(b"\xe0\x00"); cliente.close(); time.sleep(0.3)

# 4. Puerto ocupado: segunda instancia en el mismo puerto
segundo = arrancar("--host", "127.0.0.1", "--port", str(puerto))
salida2, _ = segundo.communicate(timeout=10)
revisar("Puerto ocupado → código de salida 1", segundo.returncode == 1)
revisar("Puerto ocupado → mensaje claro", "No se pudo abrir" in salida2)

broker.terminate()
salida, _ = broker.communicate(timeout=10)
revisar("Log: 'Broker iniciado'",               "Broker iniciado" in salida)
revisar("Log: cliente conectado y desconectado", "'esp32' envió DISCONNECT" in salida)
revisar("Formato: hora.milisegundos NIVEL",      salida.split()[0].count(":") == 2 and "INFO" in salida)

print(f"\n{sum(resultados)} de {len(resultados)} pruebas OK")