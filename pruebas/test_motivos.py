import re
import sys

sys.path.insert(0, ".")
from broker import motivos as M

resultados = []

def revisar(nombre, condicion, detalle=""):
    resultados.append(condicion)
    print(f"{'OK ' if condicion else 'MAL'} {nombre} {detalle}")

# 1. Todo motivo que lanza protocolo.py existe en el catálogo
codigo = open("broker/protocolo.py", encoding="utf-8").read()
usados = set(re.findall(r'ErrorProtocolo\(\s*"(\w+)"', codigo))
usados |= {"tipo_no_soportado", "tipo_invalido"}     # en protocolo.py se eligen con un if
faltan = usados - M.MOTIVOS.keys()
revisar(f"Los {len(usados)} motivos de protocolo.py están en el catálogo", not faltan, f"faltan: {faltan}" if faltan else "")

# 2. Mismos motivos anómalos que tenía broker.py (v0.1-monolito), copiados aquí
#    para que la refactorización no cambie qué se registra como WARNING
ANOMALOS_V01 = {
    "reemplazado", "violacion_protocolo", "paquete_malformado", "paquete_incompleto",
    "id_rechazado", "sin_connect", "error", "nombre_protocolo_invalido",
    "nivel_no_soportado", "flags_reservados", "connect_repetido", "flags_invalidos",
    "tipo_no_soportado", "tipo_invalido", "qos_no_soportado", "retain_no_soportado",
}
nuevos = {k for k, m in M.MOTIVOS.items() if m.anomalo}
revisar("Anómalos = los de v0.1-monolito", nuevos == ANOMALOS_V01,
        f"diferencia: {nuevos ^ ANOMALOS_V01}" if nuevos != ANOMALOS_V01 else "")

# 3. Textos
revisar("describir con cliente",
        M.describir("reemplazado", "'esp32'") == "'esp32' fue desplazado por otra conexión con el mismo Client ID")
revisar("describir con timeout",
        M.describir("timeout", "'esp32'", 90.0) == "'esp32' superó el Keep Alive (90.0s sin actividad)")
revisar("describir con dirección",
        M.describir("violacion_protocolo", "('192.168.40.16', 50000)")
        == "('192.168.40.16', 50000) envió un paquete antes de CONNECT")
revisar("clave desconocida no rompe", M.describir("inventado", "'x'") == "'x': motivo no registrado (inventado)")

# 4. Nivel de log
revisar("desconexion_limpia → INFO", M.es_anomalo("desconexion_limpia") is False)
revisar("reemplazado → WARNING", M.es_anomalo("reemplazado") is True)
revisar("desconocida → WARNING", M.es_anomalo("inventado") is True)

print(f"\n{sum(resultados)} de {len(resultados)} pruebas OK")