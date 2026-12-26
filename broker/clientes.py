"""
clientes.py — Registro de clientes conectados.

Responde a una sola pregunta: ¿qué sesión está usando cada Client ID?
No cierra conexiones ni envía nada: solo guarda y consulta el estado.
"""
import uuid


class RegistroClientes:
    """Client ID → sesión activa. Un Client ID tiene como máximo una sesión."""

    def __init__(self):
        self._sesiones = {}

    def registrar(self, client_id, sesion):
        """Asigna el Client ID a `sesion`.

        Si el ID ya lo usaba OTRA sesión, la devuelve (la desplazada), para que
        quien llama la cierre (MQTT-3.1.4-2). Si no, devuelve None.
        """
        anterior = self._sesiones.get(client_id)
        self._sesiones[client_id] = sesion
        if anterior is sesion:
            return None
        return anterior

    def eliminar_si_es(self, client_id, sesion):
        """Borra el Client ID solo si todavía pertenece a `sesion`.  (H1)

        Devuelve True si borró y False si el ID ya es de otra sesión
        (o no existe).
        """
        if self._sesiones.get(client_id) is sesion:
            del self._sesiones[client_id]
            return True
        return False

    def es_actual(self, client_id, sesion):
        """¿`sesion` sigue siendo la dueña del Client ID?"""
        return self._sesiones.get(client_id) is sesion

    def obtener(self, client_id):
        """Sesión que usa el Client ID, o None."""
        return self._sesiones.get(client_id)

    def ids(self):
        """Lista de Client IDs conectados (copia: se puede recorrer sin riesgo)."""
        return list(self._sesiones)

    def generar_id(self):
        """Client ID único para un cliente que llegó sin ID.  (H8)"""
        while True:
            candidato = f"auto-{uuid.uuid4().hex[:12].upper()}"
            if candidato not in self._sesiones:
                return candidato

    def __len__(self):
        return len(self._sesiones)

    def __contains__(self, client_id):
        return client_id in self._sesiones