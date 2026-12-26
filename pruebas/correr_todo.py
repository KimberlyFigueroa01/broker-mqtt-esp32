"""Corre todas las pruebas unitarias (pruebas/test_*.py) y muestra un resumen.

Uso, desde la raíz del repositorio:   python pruebas/correr_todo.py
"""
import pathlib
import re
import subprocess
import sys

total_ok = total = 0
fallidas = []

for archivo in sorted(pathlib.Path("pruebas").glob("test_*.py")):
    r = subprocess.run([sys.executable, str(archivo)], capture_output=True, text=True, timeout=120)
    m = re.search(r"(\d+) de (\d+) pruebas OK", r.stdout)
    ok, n = (int(m[1]), int(m[2])) if m else (0, 1)
    total_ok += ok
    total += n
    estado = "OK " if ok == n and r.returncode == 0 else "MAL"
    if estado == "MAL":
        fallidas.append(archivo.name)
    print(f"{estado} {archivo.name:<26} {ok:>3} de {n}")

print(f"\nTotal: {total_ok} de {total} pruebas OK")
if fallidas:
    print("Con fallos:", ", ".join(fallidas))
    sys.exit(1)
