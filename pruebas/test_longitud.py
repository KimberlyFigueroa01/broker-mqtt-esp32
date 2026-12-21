import sys
sys.path.insert(0, "broker")
from broker import codificar_longitud

# Valores límite de la tabla 2.4 de MQTT 3.1.1
casos = {
    0:           "00",
    127:         "7f",
    128:         "8001",
    16_383:      "ff7f",
    16_384:      "808001",
    2_097_151:   "ffff7f",
    2_097_152:   "80808001",
    268_435_455: "ffffff7f",
}

for n, esperado in casos.items():
    obtenido = codificar_longitud(n).hex()
    estado = "OK " if obtenido == esperado else "MAL"
    print(f"{estado} {n:>11} → {obtenido:<8} (esperado {esperado})")