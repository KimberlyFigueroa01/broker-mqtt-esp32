"""
protocolo.py — Codec MQTT 3.1.1 (subconjunto)

Única parte del broker que conoce el formato de los paquetes en bytes.
No guarda estado, no escribe en la red y no registra logs:
solo lee, valida y construye paquetes.
"""
import asyncio # modulo de programación asíncrona
from dataclasses import dataclass # Herramienta para crear clases que solo guardan datos

# ── Tipos de paquete (4 bits altos del primer byte) ─────────────
CONNECT     = 1
CONNACK     = 2
PUBLISH     = 3
PUBACK      = 4
PUBREC      = 5
PUBREL      = 6
PUBCOMP     = 7
SUBSCRIBE   = 8
SUBACK      = 9
UNSUBSCRIBE = 10
UNSUBACK    = 11
PINGREQ     = 12
PINGRESP    = 13
DISCONNECT  = 14

NOMBRES = {
    0: "RESERVADO", CONNECT: "CONNECT", CONNACK: "CONNACK", PUBLISH: "PUBLISH",
    PUBACK: "PUBACK", PUBREC: "PUBREC", PUBREL: "PUBREL", PUBCOMP: "PUBCOMP",
    SUBSCRIBE: "SUBSCRIBE", SUBACK: "SUBACK", UNSUBSCRIBE: "UNSUBSCRIBE",
    UNSUBACK: "UNSUBACK", PINGREQ: "PINGREQ", PINGRESP: "PINGRESP",
    DISCONNECT: "DISCONNECT", 15: "RESERVADO",
}

# Lo que un cliente puede enviar y este broker implementa
TIPOS_SOPORTADOS = {CONNECT, PUBLISH, SUBSCRIBE, PINGREQ, DISCONNECT}
# Válidos en MQTT 3.1.1, pero fuera del alcance del proyecto
TIPOS_FUERA_DE_ALCANCE = {PUBACK, PUBREC, PUBREL, PUBCOMP, UNSUBSCRIBE}
# Flags obligatorios del encabezado fijo (MQTT-2.2.2-1). PUBLISH no está: sus flags varían
FLAGS_FIJOS = {CONNECT: 0b0000, SUBSCRIBE: 0b0010, PINGREQ: 0b0000, DISCONNECT: 0b0000}

# ── Códigos de retorno ───────────────────────────────────────────
CONNACK_ACEPTADO            = 0x00
CONNACK_VERSION_NO_ACEPTADA = 0x01
CONNACK_ID_RECHAZADO        = 0x02
SUBACK_QOS0                 = 0x00
SUBACK_FALLO                = 0x80

# ── Límites del formato ──────────────────────────────────────────
LONGITUD_MAXIMA = 268_435_455      # 4 bytes de Remaining Length (MQTT 2.2.3)
PROTOCOLO_MQTT  = b"\x00\x04MQTT"  # nombre del protocolo con su longitud
NIVEL_MQTT_311  = 4 

class ErrorProtocolo(Exception):
    """El cliente violó MQTT 3.1.1: la conexión debe cerrarse.

    motivo    -> clave de motivos.py (qué regla se violó)
    detalle   -> texto para el log (qué llegó exactamente)
    respuesta -> paquete a enviar ANTES de cerrar, si la especificación lo pide
                 (por ejemplo, CONNACK 0x01 cuando el nivel no es 4)
    """

    def __init__(self, motivo, detalle="", respuesta=None):
        super().__init__(f"{motivo}: {detalle}" if detalle else motivo)
        self.motivo = motivo
        self.detalle = detalle
        self.respuesta = respuesta


def codificar_longitud(n):
    """Entero → 1 a 4 bytes de Remaining Length (MQTT 2.2.3)."""
    if not 0 <= n <= LONGITUD_MAXIMA:
        raise ValueError(f"Remaining Length fuera de rango: {n}")
    salida = bytearray()
    while True:
        byte = n % 128          # los 7 bits menos significativos
        n //= 128               # lo que falta por codificar
        if n > 0:
            byte |= 0x80        # bit de continuación: viene otro byte
        salida.append(byte)
        if n == 0:
            return bytes(salida)


async def leer_longitud(reader):
    """1 a 4 bytes de Remaining Length → entero (MQTT 2.2.3)."""
    longitud = 0
    multiplicador = 1
    for _ in range(4):
        b = (await reader.readexactly(1))[0]
        longitud += (b & 0x7F) * multiplicador
        if not b & 0x80:
            return longitud
        multiplicador *= 128
    raise ErrorProtocolo("paquete_malformado", "Remaining Length de más de 4 bytes")

@dataclass(frozen=True)
class Paquete:
    """Un paquete recibido: encabezado fijo ya validado + cuerpo sin interpretar."""
    tipo: int
    flags: int
    cuerpo: bytes

    @property
    def nombre(self):
        return NOMBRES[self.tipo]


def validar_encabezado(tipo, flags, conectado):
    """Las 4 reglas que se revisan con solo el primer byte."""
    nombre = NOMBRES[tipo]

    # H3 · MQTT-3.1.0-1: el primer paquete debe ser CONNECT
    if not conectado and tipo != CONNECT:
        raise ErrorProtocolo("violacion_protocolo", f"{nombre} antes de CONNECT")

    # H7 · MQTT-3.1.0-2: solo un CONNECT por conexión
    if conectado and tipo == CONNECT:
        raise ErrorProtocolo("connect_repetido")

    # H11 · ¿tipo que este broker procesa?
    if tipo not in TIPOS_SOPORTADOS:
        motivo = "tipo_no_soportado" if tipo in TIPOS_FUERA_DE_ALCANCE else "tipo_invalido"
        raise ErrorProtocolo(motivo, nombre)

    # H9 · MQTT-2.2.2-2: flags fijos del encabezado
    esperado = FLAGS_FIJOS.get(tipo)
    if esperado is not None and flags != esperado:
        raise ErrorProtocolo("flags_invalidos", f"{nombre} con flags {flags:04b}")


async def leer_paquete(reader, conectado, timeout):
    """Lee un paquete completo de la red.

    Devuelve un Paquete, o None si el cliente cerró la conexión limpiamente.
    Lanza ErrorProtocolo si el paquete viola MQTT 3.1.1, y
    asyncio.TimeoutError si no llega nada en `timeout` segundos (Keep Alive).
    """
    primer = await asyncio.wait_for(reader.read(1), timeout)
    if not primer:
        return None

    tipo = primer[0] >> 4
    flags = primer[0] & 0x0F
    validar_encabezado(tipo, flags, conectado)

    longitud = await leer_longitud(reader)
    cuerpo = await reader.readexactly(longitud) if longitud else b""
    return Paquete(tipo, flags, cuerpo)