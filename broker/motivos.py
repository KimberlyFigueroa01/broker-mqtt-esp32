"""
motivos.py — Catálogo de motivos de desconexión.

Cada vez que el broker cierra una conexión, registra POR QUÉ. Este módulo
reúne en un solo lugar todos los motivos posibles: el texto que aparece en
el log y si se trata de algo normal (INFO) o de una anomalía (WARNING).
"""
from dataclasses import dataclass


@dataclass(frozen=True)
class Motivo:
    mensaje: str        # plantilla: {quien} = cliente o dirección, {timeout} = segundos
    anomalo: bool       # True → WARNING en el log;  False → INFO


MOTIVOS = {
    # ── Cierres normales ─────────────────────────────────────────
    "desconexion_limpia": Motivo("{quien} envió DISCONNECT", False),
    "cierre_tcp":         Motivo("{quien} cerró el socket sin enviar DISCONNECT", False),
    "timeout":            Motivo("{quien} superó el Keep Alive ({timeout}s sin actividad)", False),
    "desconocido":        Motivo("{quien}: conexión terminada (apagado del broker u otra causa)", False),

    # ── Sesión ───────────────────────────────────────────────────
    "reemplazado":        Motivo("{quien} fue desplazado por otra conexión con el mismo Client ID", True),
    "sin_connect":        Motivo("{quien} no envió CONNECT dentro del periodo de gracia ({timeout}s)", True),

    # ── Violaciones de MQTT 3.1.1 ────────────────────────────────
    "violacion_protocolo":       Motivo("{quien} envió un paquete antes de CONNECT", True),
    "connect_repetido":          Motivo("{quien} envió un segundo CONNECT en la misma conexión", True),
    "nombre_protocolo_invalido": Motivo("{quien} no habla MQTT (nombre de protocolo inválido)", True),
    "nivel_no_soportado":        Motivo("{quien} pidió una versión distinta de MQTT 3.1.1", True),
    "flags_reservados":          Motivo("{quien} envió el bit reservado de Connect Flags en 1", True),
    "id_rechazado":              Motivo("{quien} pidió Clean Session = 0 sin Client ID", True),
    "flags_invalidos":           Motivo("{quien} envió flags inválidos en el encabezado fijo", True),
    "tipo_invalido":             Motivo("{quien} envió un tipo de paquete que un cliente no puede enviar", True),
    "paquete_malformado":        Motivo("{quien} envió un paquete malformado", True),
    "paquete_incompleto":        Motivo("{quien} cerró el socket a mitad de un paquete", True),

    # ── Fuera del alcance del proyecto ───────────────────────────
    "tipo_no_soportado":   Motivo("{quien} envió un tipo de paquete fuera del alcance (QoS 1/2 o UNSUBSCRIBE)", True),
    "qos_no_soportado":    Motivo("{quien} publicó con QoS 1 o 2 (fuera de alcance)", True),
    "retain_no_soportado": Motivo("{quien} publicó con RETAIN=1 (fuera de alcance)", True),

    # ── Fallo del propio broker ──────────────────────────────────
    "error":               Motivo("{quien} provocó una excepción no controlada", True),
}


def describir(clave, quien, timeout=None):
    """Texto del motivo para el log. Una clave desconocida no rompe el broker."""
    motivo = MOTIVOS.get(clave)
    if motivo is None:
        return f"{quien}: motivo no registrado ({clave})"
    return motivo.mensaje.format(quien=quien, timeout=timeout)


def es_anomalo(clave):
    """True si el motivo debe registrarse como WARNING. Lo desconocido se trata como anómalo."""
    motivo = MOTIVOS.get(clave)
    return True if motivo is None else motivo.anomalo