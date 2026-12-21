import argparse
import asyncio
import logging
import uuid  # se importa para generar un ID único si el cliente no envía uno

log = logging.getLogger("broker")

# Motivos de desconexión que se registran como WARNING (el resto, como INFO)
MOTIVOS_ANOMALOS = {
    "reemplazado",
    "violacion_protocolo",
    "paquete_malformado",
    "paquete_incompleto",
    "id_rechazado",
    "sin_connect",
    "error",
    "nombre_protocolo_invalido",
    "nivel_no_soportado",
    "flags_reservados",
    "connect_repetido",
    "flags_invalidos",
    "tipo_no_soportado",
    "tipo_invalido",
    "qos_no_soportado",
    "retain_no_soportado",
}

TIPOS_MQTT = {
    0:  'RESERVADO',
    1:  'CONNECT',
    2:  'CONNACK',
    3:  'PUBLISH',
    4:  'PUBACK',
    5:  'PUBREC',
    6:  'PUBREL',
    7:  'PUBCOMP',
    8:  'SUBSCRIBE',
    9:  'SUBACK',
    10: 'UNSUBSCRIBE',
    11: 'UNSUBACK',
    12: 'PINGREQ',
    13: 'PINGRESP',
    14: 'DISCONNECT',
    15: 'RESERVADO',
}

# Tipos que un cliente puede enviar y este broker implementa
TIPOS_SOPORTADOS = {1, 3, 8, 12, 14}
# Tipos válidos en MQTT 3.1.1 pero fuera del alcance (QoS 1/2 y UNSUBSCRIBE)
TIPOS_FUERA_DE_ALCANCE = {4, 5, 6, 7, 10}
# Flags obligatorios del encabezado fijo (MQTT-2.2.2-1). PUBLISH no está: sus flags son variables
FLAGS_FIJOS = {1: 0x0, 8: 0x2, 12: 0x0, 14: 0x0}

# clave: client_id
# valor: { 'writer': writer, 'topics': [lista de topics] }
clientes = {}

# ─────────────────────────────────────────────
async def leer_longitud(reader):
    longitud = 0
    multiplicador = 1
    while True:
        byte = await reader.read(1)
        if not byte:
            return None
        b = byte[0]
        longitud += (b & 0x7F) * multiplicador
        if b & 0x80 == 0:
            break
        multiplicador *= 128
        if multiplicador > 128 * 128 * 128:
            return None
    return longitud

def codificar_longitud(n):
    """Codifica el Remaining Length en 1 a 4 bytes (MQTT 3.1.1, sección 2.2.3)."""
    if n < 0 or n > 268_435_455:
        raise ValueError(f"Remaining Length fuera de rango: {n}")
    salida = bytearray()
    while True:
        byte = n % 128
        n //= 128
        if n > 0:
            byte |= 0x80          # quedan más bytes
        salida.append(byte)
        if n == 0:
            return bytes(salida)

async def procesar_connect(resto, writer):
    # ── 0. Tamaño mínimo: 10 bytes de Variable Header + 2 de longitud del Client ID
    if len(resto) < 12:
        return None, "paquete_malformado"

    # ── 1. Nombre del protocolo (bytes 0-5): 00 04 'MQTT'  (MQTT-3.1.2-1)
    if resto[0:6] != b"\x00\x04MQTT":
        log.warning("Nombre de protocolo inválido: %r → se cierra sin CONNACK", resto[0:6])
        return None, "nombre_protocolo_invalido"

    # ── 2. Nivel (byte 6): 4 = MQTT 3.1.1  (MQTT-3.1.2-2)
    nivel = resto[6]
    if nivel != 4:
        writer.write(bytes([0x20, 0x02, 0x00, 0x01]))   # 0x01 = versión no aceptada
        await writer.drain()
        log.warning("Nivel de protocolo %d no soportado → CONNACK 0x01", nivel)
        return None, "nivel_no_soportado"

    # ── 3. Connect Flags (byte 7): bit 0 reservado, debe ser 0  (MQTT-3.1.2-3)
    connect_flags = resto[7]
    if connect_flags & 0x01:
        log.warning("Bit reservado de Connect Flags en 1 → se cierra")
        return None, "flags_reservados"
    clean_session = bool(connect_flags & 0x02)  # bit 1 = Clean Session

    # ── 4. Keep Alive (bytes 8-9)
    keep_alive = (resto[8] << 8) | resto[9]
    log.debug("Keep Alive: %d segundos", keep_alive)

    pos = 10  # fin del Variable Header
    
    # leer longitud del Client ID (2 bytes)
    largo_id = (resto[pos] << 8) | resto[pos + 1]
    pos += 2
    if pos + largo_id > len(resto):
        log.warning("CONNECT con Client ID truncado")
        return None, "paquete_malformado"

    # leer el Client ID
    client_id = resto[pos: pos + largo_id].decode('utf-8')

    # MQTT-3.1.3-6/7/8: ID vacío
    if client_id == "":
        if not clean_session:
            writer.write(bytes([0x20, 0x02, 0x00, 0x02]))   # 0x02 = identificador rechazado
            await writer.drain()
            log.warning("ID vacío con Clean Session = 0 → CONNACK 0x02")
            return None, "id_rechazado"
        client_id = f"auto-{uuid.uuid4().hex[:12].upper()}"
        log.info("ID vacío → asignado '%s'", client_id)

    log.debug("Client ID: %s", client_id)

    # si ya existía ese client_id, cerrar la conexión anterior
    if client_id in clientes:
        log.warning("'%s' ya conectado — cerrando sesión anterior", client_id)
        try:
            clientes[client_id]['writer'].close()
        except Exception:
            pass

    # guardar nuevo cliente
    clientes[client_id] = {'writer': writer, 'topics': [], 'keep_alive': keep_alive}
    log.debug("Clientes conectados: %s", list(clientes.keys()))

    # enviar CONNACK
    connack = bytes([0x20, 0x02, 0x00, 0x00])
    writer.write(connack)
    await writer.drain()
    log.debug("CONNACK enviado a '%s'", client_id)

    return client_id, keep_alive


async def procesar_subscribe(resto, writer, client_id):
    # ── 1. Packet ID (2 bytes), distinto de 0  (MQTT-2.3.1-1)
    if len(resto) < 2:
        return "paquete_malformado"
    packet_id = resto[0:2]
    if packet_id == b"\x00\x00":
        log.warning("'%s': SUBSCRIBE con Packet ID 0", client_id)
        return "paquete_malformado"

    # ── 2. Al menos un filtro  (MQTT-3.8.3-3)
    pos = 2
    if pos >= len(resto):
        log.warning("'%s': SUBSCRIBE sin filtros", client_id)
        return "paquete_malformado"

    # ── 3. Leer todos los filtros; se guardan solo si TODO el paquete es válido
    codigos = []
    aceptados = []
    while pos < len(resto):
        if pos + 2 > len(resto):
            return "paquete_malformado"                     # longitud truncada
        largo_topic = int.from_bytes(resto[pos:pos + 2], "big")
        pos += 2
        if largo_topic == 0 or pos + largo_topic + 1 > len(resto):
            return "paquete_malformado"                     # filtro vacío o truncado
        topic = resto[pos:pos + largo_topic].decode("utf-8")
        pos += largo_topic
        qos = resto[pos]
        pos += 1
        if qos > 2:                                         # QoS 3 o bits reservados (MQTT-3.8.3-4)
            log.warning("'%s': QoS pedido inválido (%d) en '%s'", client_id, qos, topic)
            return "paquete_malformado"

        if '+' in topic or '#' in topic:                    # comodines: fuera de alcance (H4)
            codigos.append(0x80)
            log.warning("'%s': suscripción RECHAZADA '%s' (comodines no soportados)", client_id, topic)
            continue

        codigos.append(0x00)                                # solo se concede QoS 0
        aceptados.append(topic)
        log.info("'%s': suscripción '%s' (QoS pedido %d, concedido 0)", client_id, topic, qos)

    # ── 4. Paquete válido: guardar suscripciones
    for topic in aceptados:
        if topic not in clientes[client_id]['topics']:
            clientes[client_id]['topics'].append(topic)
    log.debug("Topics de '%s': %s", client_id, clientes[client_id]['topics'])

    # ── 5. SUBACK
    cuerpo = packet_id + bytes(codigos)
    writer.write(bytes([0x90]) + codificar_longitud(len(cuerpo)) + cuerpo)
    await writer.drain()
    log.debug("SUBACK enviado a '%s': %s", client_id, codigos)
    return None


async def procesar_publish(resto, flags):
    # ── 1. Flags de PUBLISH: DUP (bit 3), QoS (bits 2-1), RETAIN (bit 0)
    dup    = bool(flags & 0x08)
    qos    = (flags >> 1) & 0x03
    retain = bool(flags & 0x01)

    if qos == 3:                                   # MQTT-3.3.1-4
        log.warning("PUBLISH con QoS 3")
        return "paquete_malformado"
    if qos == 0 and dup:                           # MQTT-3.3.1-2
        log.warning("PUBLISH con DUP=1 y QoS 0")
        return "paquete_malformado"
    if qos > 0:                                    # fuera de alcance
        log.warning("PUBLISH con QoS %d no soportado", qos)
        return "qos_no_soportado"
    if retain:                                     # fuera de alcance
        log.warning("PUBLISH con RETAIN=1 no soportado")
        return "retain_no_soportado"

    # ── 2. Nombre del tópico: no vacío, sin comodines, sin truncar
    if len(resto) < 2:
        return "paquete_malformado"
    largo_topic = int.from_bytes(resto[0:2], "big")
    if largo_topic == 0 or 2 + largo_topic > len(resto):
        return "paquete_malformado"
    topic = resto[2:2 + largo_topic].decode("utf-8")
    if '+' in topic or '#' in topic:               # MQTT-3.3.2-2
        log.warning("PUBLISH con comodín en el tópico '%s'", topic)
        return "paquete_malformado"

    # ── 3. Payload (QoS 0: no hay Packet ID)
    payload = resto[2 + largo_topic:]
    log.debug("Topic: '%s' | Payload: %r", topic, payload)

    # ── 4. Construir el PUBLISH una sola vez y reenviar
    topic_bytes = topic.encode("utf-8")
    var_header  = len(topic_bytes).to_bytes(2, "big") + topic_bytes
    paquete     = bytes([0x30]) + codificar_longitud(len(var_header) + len(payload)) + var_header + payload

    enviado_a = []
    for cid, datos in list(clientes.items()):
        if topic in datos['topics']:
            try:
                datos['writer'].write(paquete)
                await datos['writer'].drain()
                enviado_a.append(cid)
            except Exception as e:
                log.warning("Error reenviando a '%s': %s", cid, e)

    if enviado_a:
        log.debug("Reenviado a: %s", enviado_a)
    else:
        log.debug("Nadie suscrito a '%s'", topic)
    return None


async def manejar_cliente(reader, writer):
    direccion = writer.get_extra_info('peername')
    log.info("[+] Cliente conectado desde %s", direccion)

    client_id = None
    timeout_actual = 30 #tiempo de gracia antes de que llegue el primer CONNECT
    motivo_desconexion = "desconocido"

    try:
        while True:
            try:
                primer_byte = await asyncio.wait_for(reader.read(1), timeout=timeout_actual)
            except asyncio.TimeoutError:
                motivo_desconexion = "timeout"
                break

            if not primer_byte:
                motivo_desconexion = "cierre_tcp"
                break

            tipo  = primer_byte[0] >> 4
            flags = primer_byte[0] & 0x0F
            nombre = TIPOS_MQTT.get(tipo, f'DESCONOCIDO({tipo})')

            # H3 · MQTT-3.1.0-1: el primer paquete de la conexión debe ser CONNECT
            if client_id is None and tipo != 1:
                motivo_desconexion = "violacion_protocolo"
                log.warning("%s envió %s sin CONNECT previo — se cierra", direccion, nombre)
                break

            # H7 · MQTT-3.1.0-2: un segundo CONNECT en la misma conexión es una violación del protocolo
            if tipo == 1 and client_id is not None:
                motivo_desconexion = "connect_repetido"
                log.warning("'%s' envió un segundo CONNECT — se cierra", client_id)
                break

            # H11: ¿tipo soportado?
            if tipo not in TIPOS_SOPORTADOS:
                motivo_desconexion = ("tipo_no_soportado" if tipo in TIPOS_FUERA_DE_ALCANCE
                                      else "tipo_invalido")
                log.warning("%s envió %s → se cierra (%s)", direccion, nombre, motivo_desconexion)
                break

            # H9: flags del encabezado fijo (MQTT-2.2.2-2)
            if tipo in FLAGS_FIJOS and flags != FLAGS_FIJOS[tipo]:
                motivo_desconexion = "flags_invalidos"
                log.warning("%s envió %s con flags %s → se cierra",
                            direccion, nombre, format(flags, "04b"))
                break

            longitud = await leer_longitud(reader)
            if longitud is None:
                motivo_desconexion = "paquete_malformado"
                break

            resto = b''
            if longitud > 0:
                resto = await reader.readexactly(longitud)

            log.debug("-> Paquete: %s | flags: %s | longitud: %s bytes", nombre, flags, longitud)

            if tipo == 1:    # CONNECT
                client_id, dato = await procesar_connect(resto, writer)
                if client_id is None:
                    motivo_desconexion = dato      # el motivo que devolvió procesar_connect
                    break
                keep_alive = dato
                timeout_actual = keep_alive * 1.5 if keep_alive > 0 else None

            elif tipo == 8:  # SUBSCRIBE
                motivo = await procesar_subscribe(resto, writer, client_id)
                if motivo:
                    motivo_desconexion = motivo
                    break

            elif tipo == 3:  # PUBLISH
                motivo = await procesar_publish(resto, flags)
                if motivo:
                    motivo_desconexion = motivo
                    break

            elif tipo == 12: # PINGREQ
                # responder PINGRESP para mantener la conexión viva
                writer.write(bytes([0xD0, 0x00]))
                await writer.drain()
                log.debug("PINGRESP enviado a '%s'", client_id)

            elif tipo == 14: # DISCONNECT
                motivo_desconexion = "desconexion_limpia"
                log.debug("Cliente '%s' se desconectó limpiamente", client_id)
                break

    except asyncio.IncompleteReadError:
        motivo_desconexion = "paquete_incompleto"

    except Exception as e:
        motivo_desconexion = "error"
        log.error("[!] Error con '%s' %s: %s", client_id, direccion, e)

    finally:
        # ¿esta conexión fue desplazada por otra con el mismo Client ID?
        entrada = clientes.get(client_id) if client_id is not None else None
        if entrada is not None and entrada['writer'] is not writer:
            motivo_desconexion = "reemplazado"

        # sin CONNECT no hay Keep Alive negociado: venció el periodo de gracia
        if motivo_desconexion == "timeout" and client_id is None:
            motivo_desconexion = "sin_connect"

        # sin CONNECT no hay Client ID: se identifica por la dirección
        quien = f"'{client_id}'" if client_id is not None else str(direccion)

        mensajes = {
            "desconexion_limpia":  f"{quien} envió DISCONNECT",
            "cierre_tcp":          f"{quien} cerró el socket sin enviar DISCONNECT",
            "timeout":             f"{quien} superó el Keep Alive ({timeout_actual}s sin actividad)",
            "reemplazado":         f"{quien} fue desplazado por otra conexión con el mismo Client ID",
            "violacion_protocolo": f"{direccion} envió un paquete antes de CONNECT",
            "id_rechazado":        f"{direccion} pidió Clean Session = 0 sin Client ID",
            "paquete_malformado":  f"{quien} envió un paquete malformado",
            "paquete_incompleto":  f"{quien} cerró el socket a mitad de un paquete",
            "error":               f"{quien} provocó una excepción no controlada",
            "sin_connect":         f"{direccion} no envió CONNECT dentro del periodo de gracia ({timeout_actual}s)",
            "desconocido":         f"{quien}: conexión terminada (apagado del broker u otra causa)",
            "nombre_protocolo_invalido": f"{direccion} no habla MQTT (nombre de protocolo inválido)",
            "nivel_no_soportado":        f"{direccion} pidió una versión distinta de MQTT 3.1.1",
            "flags_reservados":          f"{direccion} envió el bit reservado de Connect Flags en 1",
            "connect_repetido":          f"{quien} envió un segundo CONNECT en la misma conexión",
            "flags_invalidos":     f"{quien} envió flags inválidos en el encabezado fijo",
            "tipo_no_soportado":   f"{quien} envió un tipo de paquete fuera del alcance (QoS 1/2 o UNSUBSCRIBE)",
            "tipo_invalido":       f"{quien} envió un tipo de paquete que un cliente no puede enviar",
            "qos_no_soportado":    f"{quien} publicó con QoS 1 o 2 (fuera de alcance)",
            "retain_no_soportado": f"{quien} publicó con RETAIN=1 (fuera de alcance)",
        }
        nivel = logging.WARNING if motivo_desconexion in MOTIVOS_ANOMALOS else logging.INFO
        log.log(
            nivel,
            "[-] Desconectado: %s | Motivo: %s",
            direccion,
            mensajes.get(motivo_desconexion, motivo_desconexion),
        )

        if entrada is not None and entrada['writer'] is writer:
            del clientes[client_id]
            log.debug("'%s' eliminado del diccionario", client_id)

        log.debug("Clientes activos: %s", list(clientes.keys()))
        writer.close()
        await writer.wait_closed()

# ─────────────────────────────────────────────
async def main(host, port):
    servidor = await asyncio.start_server(
        manejar_cliente,
        host,
        port
    )
    direccion = servidor.sockets[0].getsockname()
    log.info("[*] Broker iniciado en %s", direccion)
    log.debug("[*] Esperando conexiones...")
    async with servidor:
        await servidor.serve_forever()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=1883)
    parser.add_argument("--log", choices=["DEBUG", "INFO", "WARNING"], default="INFO")
    args = parser.parse_args()
    logging.basicConfig(
        level=args.log,
        format="%(asctime)s.%(msecs)03d %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )
    asyncio.run(main(args.host, args.port))