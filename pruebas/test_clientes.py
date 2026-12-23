import sys

sys.path.insert(0, ".")
from broker.clientes import RegistroClientes

resultados = []

def revisar(nombre, condicion):
    resultados.append(condicion)
    print(f"{'OK ' if condicion else 'MAL'} {nombre}")

# Para estas pruebas, una "sesión" puede ser cualquier objeto:
# al registro solo le importa si dos sesiones son LA MISMA (is).
sesion_a = object()
sesion_b = object()

r = RegistroClientes()

# Registro normal
revisar("Registrar un ID nuevo no desplaza a nadie", r.registrar("esp32", sesion_a) is None)
revisar("El ID queda registrado",                   "esp32" in r and r.obtener("esp32") is sesion_a)

# H1 · Client ID duplicado
desplazada = r.registrar("esp32", sesion_b)
revisar("Mismo ID, otra sesión → devuelve la desplazada", desplazada is sesion_a)
revisar("El ID ahora es de la sesión nueva",              r.obtener("esp32") is sesion_b)
revisar("La sesión vieja ya no es la actual",             not r.es_actual("esp32", sesion_a))
revisar("H1: la vieja NO puede borrar a la nueva",        r.eliminar_si_es("esp32", sesion_a) is False)
revisar("H1: la nueva sigue registrada",                  r.obtener("esp32") is sesion_b)
revisar("La nueva sí se puede borrar a sí misma",         r.eliminar_si_es("esp32", sesion_b) is True)
revisar("Después de borrar, el ID ya no existe",          "esp32" not in r and len(r) == 0)

# Casos borde
revisar("Registrar dos veces la misma sesión no la desplaza", r.registrar("x", sesion_a) is None and r.registrar("x", sesion_a) is None)
revisar("Borrar un ID que no existe → False",               r.eliminar_si_es("no_existe", sesion_a) is False)
r.registrar("y", sesion_b)
revisar("ids() devuelve los conectados",                    sorted(r.ids()) == ["x", "y"])
lista = r.ids(); r.eliminar_si_es("x", sesion_a)
revisar("ids() es una copia: borrar no la cambia",          sorted(lista) == ["x", "y"])

# H8 · IDs automáticos
generados = {r.generar_id() for _ in range(1000)}
revisar("generar_id: formato auto-XXXXXXXXXXXX",            all(g.startswith("auto-") and len(g) == 17 for g in generados))
revisar("generar_id: 1000 IDs, todos distintos",            len(generados) == 1000)
revisar("generar_id: ninguno choca con los conectados",     not any(g in r for g in generados))

print(f"\n{sum(resultados)} de {len(resultados)} pruebas OK")