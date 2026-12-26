"""
suscripciones.py — Quién quiere recibir qué tópico.

Guarda las suscripciones y responde: ¿a qué clientes hay que entregar un
PUBLISH de este tópico? No envía nada ni conoce las conexiones.

Alcance: solo tópicos exactos. Los filtros con comodines (+, #) son válidos
en MQTT, pero este broker no los implementa y los rechaza con 0x80.  (H4)
"""
from .protocolo import SUBACK_QOS0, SUBACK_FALLO

COMODINES = ("+", "#")


class Suscripciones:

    def __init__(self):
        self._por_topic = {}     # "sala1/dht11" → {"esp32_eco", "sub1"}
        self._por_cliente = {}   # "esp32_eco"   → {"sala1/dht11"}

    def suscribir(self, client_id, filtro):
        """Suscribe el cliente al filtro. Devuelve el código para el SUBACK."""
        if any(c in filtro for c in COMODINES):
            return SUBACK_FALLO                                   # H4
        self._por_topic.setdefault(filtro, set()).add(client_id)
        self._por_cliente.setdefault(client_id, set()).add(filtro)
        return SUBACK_QOS0

    def suscriptores(self, topic):
        """Client IDs suscritos a `topic` (copia: se puede recorrer sin riesgo)."""
        return list(self._por_topic.get(topic, ()))

    def eliminar_cliente(self, client_id):
        """Quita todas las suscripciones del cliente. Devuelve cuántas quitó."""
        filtros = self._por_cliente.pop(client_id, set())
        for filtro in filtros:
            clientes = self._por_topic[filtro]
            clientes.discard(client_id)
            if not clientes:                      # nadie más: se borra el tópico
                del self._por_topic[filtro]
        return len(filtros)

    def filtros_de(self, client_id):
        """Filtros del cliente, ordenados (para los logs)."""
        return sorted(self._por_cliente.get(client_id, ()))

    def topics(self):
        """Tópicos con al menos un suscriptor."""
        return sorted(self._por_topic)