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

# ══ Parte 2 · Lectura del cuerpo de CONNECT, SUBSCRIBE y PUBLISH ══════

@dataclass(frozen=True)
class Connect:
    client_id: str
    clean_session: bool
    keep_alive: int


@dataclass(frozen=True)
class Subscribe:
    packet_id: bytes
    filtros: tuple          # ((filtro, qos_pedido), ...)


@dataclass(frozen=True)
class Publish:
    topic: str
    payload: bytes

def _leer_cadena(cuerpo, pos):
    """Cadena MQTT (2 bytes de longitud + texto UTF-8) que empieza en `pos`.

    Devuelve (texto, posición donde termina).
    """
    if pos + 2 > len(cuerpo):
        raise ErrorProtocolo("paquete_malformado", "falta la longitud de una cadena")
    largo = int.from_bytes(cuerpo[pos:pos + 2], "big")
    inicio = pos + 2
    fin = inicio + largo
    if fin > len(cuerpo):
        raise ErrorProtocolo("paquete_malformado", "cadena cortada")
    try:
        texto = cuerpo[inicio:fin].decode("utf-8")
    except UnicodeDecodeError:
        raise ErrorProtocolo("paquete_malformado", "cadena que no es UTF-8 válido")
    return texto, fin

def parsear_connect(cuerpo):
    """Cuerpo de CONNECT → Connect.  (H6 y H8)"""
    if len(cuerpo) < 12:
        raise ErrorProtocolo("paquete_malformado", "CONNECT de menos de 12 bytes")

    if cuerpo[0:6] != PROTOCOLO_MQTT:                       # MQTT-3.1.2-1
        raise ErrorProtocolo("nombre_protocolo_invalido", repr(cuerpo[0:6]))

    nivel = cuerpo[6]
    if nivel != NIVEL_MQTT_311:                              # MQTT-3.1.2-2
        raise ErrorProtocolo("nivel_no_soportado", f"nivel {nivel}",
                             respuesta=Paquetes.connack(CONNACK_VERSION_NO_ACEPTADA))

    flags = cuerpo[7]
    if flags & 0x01:                                         # MQTT-3.1.2-3
        raise ErrorProtocolo("flags_reservados")
    clean_session = bool(flags & 0x02)

    keep_alive = int.from_bytes(cuerpo[8:10], "big")

    client_id, _ = _leer_cadena(cuerpo, 10)
    if client_id == "" and not clean_session:                # MQTT-3.1.3-8
        raise ErrorProtocolo("id_rechazado",
                             respuesta=Paquetes.connack(CONNACK_ID_RECHAZADO))

    return Connect(client_id, clean_session, keep_alive)

def parsear_subscribe(cuerpo):
    """Cuerpo de SUBSCRIBE → Subscribe.  (H9)"""
    if len(cuerpo) < 2:
        raise ErrorProtocolo("paquete_malformado", "SUBSCRIBE sin Packet ID")
    packet_id = cuerpo[0:2]
    if packet_id == b"\x00\x00":                             # MQTT-2.3.1-1
        raise ErrorProtocolo("paquete_malformado", "SUBSCRIBE con Packet ID 0")

    filtros = []
    pos = 2
    while pos < len(cuerpo):
        filtro, pos = _leer_cadena(cuerpo, pos)
        if filtro == "":                                     # MQTT-4.7.3-1
            raise ErrorProtocolo("paquete_malformado", "filtro vacío")
        if pos >= len(cuerpo):
            raise ErrorProtocolo("paquete_malformado", f"falta el QoS de '{filtro}'")
        qos = cuerpo[pos]
        pos += 1
        if qos > 2:                                          # MQTT-3.8.3-4
            raise ErrorProtocolo("paquete_malformado", f"QoS pedido {qos} en '{filtro}'")
        filtros.append((filtro, qos))

    if not filtros:                                          # MQTT-3.8.3-3
        raise ErrorProtocolo("paquete_malformado", "SUBSCRIBE sin filtros")

    return Subscribe(packet_id, tuple(filtros))

def parsear_publish(cuerpo, flags):
    """Cuerpo de PUBLISH (y sus flags) → Publish.  (H10)"""
    dup    = bool(flags & 0b1000)
    qos    = (flags >> 1) & 0b11
    retain = bool(flags & 0b0001)

    if qos == 3:                                             # MQTT-3.3.1-4
        raise ErrorProtocolo("paquete_malformado", "PUBLISH con QoS 3")
    if qos == 0 and dup:                                     # MQTT-3.3.1-2
        raise ErrorProtocolo("paquete_malformado", "PUBLISH con DUP=1 y QoS 0")
    if qos > 0:
        raise ErrorProtocolo("qos_no_soportado", f"QoS {qos}")
    if retain:
        raise ErrorProtocolo("retain_no_soportado")

    topic, pos = _leer_cadena(cuerpo, 0)
    if topic == "":                                          # MQTT-4.7.3-1
        raise ErrorProtocolo("paquete_malformado", "tópico vacío")
    if "+" in topic or "#" in topic:                         # MQTT-3.3.2-2
        raise ErrorProtocolo("paquete_malformado", f"comodín en el tópico '{topic}'")

    return Publish(topic, cuerpo[pos:])

# ══ Parte 3 · Construcción de paquetes (se completa en la parte 3) ════

class Paquetes:
    """Paquetes que envía el broker. Cada método devuelve los bytes listos para escribir."""

    @staticmethod
    def connack(codigo):
        """CONNACK: 20 02 00 <código>."""
        return bytes([CONNACK << 4, 0x02, 0x00, codigo])

    @staticmethod
    def pingresp():
        """PINGRESP: d0 00 (sin cuerpo)."""
        return bytes([PINGRESP << 4, 0x00])

    @staticmethod
    def suback(packet_id, codigos):
        """SUBACK: 90 <RL> <Packet ID> <un código por filtro>."""
        cuerpo = packet_id + bytes(codigos)
        return bytes([SUBACK << 4]) + codificar_longitud(len(cuerpo)) + cuerpo

    @staticmethod
    def publish(topic, payload):
        """PUBLISH QoS 0, sin DUP ni RETAIN: 30 <RL> <tópico> <payload>."""
        topic_bytes = topic.encode("utf-8")
        cuerpo = len(topic_bytes).to_bytes(2, "big") + topic_bytes + payload
        return bytes([PUBLISH << 4]) + codificar_longitud(len(cuerpo)) + cuerpo