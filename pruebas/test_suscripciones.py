import sys

sys.path.insert(0, ".")
from broker.suscripciones import Suscripciones

resultados = []

def revisar(nombre, condicion):
    resultados.append(condicion)
    print(f"{'OK ' if condicion else 'MAL'} {nombre}")

s = Suscripciones()

# Suscripción normal
revisar("Suscribir tópico exacto → 0x00",          s.suscribir("eco", "sala1/dht11") == 0x00)
revisar("El tópico tiene un suscriptor",           s.suscriptores("sala1/dht11") == ["eco"])
revisar("Suscribirse dos veces no duplica",        s.suscribir("eco", "sala1/dht11") == 0x00 and s.suscriptores("sala1/dht11") == ["eco"])
s.suscribir("sub1", "sala1/dht11")
revisar("Dos clientes en el mismo tópico",         sorted(s.suscriptores("sala1/dht11")) == ["eco", "sub1"])
revisar("Tópico sin suscriptores → lista vacía",   s.suscriptores("nadie/aqui") == [])

# H4 · Comodines
revisar("Filtro con '#' → 0x80",                   s.suscribir("eco", "sala1/#") == 0x80)
revisar("Filtro con '+' → 0x80",                   s.suscribir("eco", "+/dht11") == 0x80)
revisar("Los comodines no se guardan",             s.filtros_de("eco") == ["sala1/dht11"])

# Coincidencia exacta
s.suscribir("pub", "sala1/dht11/eco")
revisar("'sala1/dht11' no recibe 'sala1/dht11/eco'", "eco" not in s.suscriptores("sala1/dht11/eco"))
revisar("'sala1/dht11/eco' no recibe 'sala1/dht11'", "pub" not in s.suscriptores("sala1/dht11"))
revisar("Distingue mayúsculas: 'Sala1/dht11' ≠ 'sala1/dht11'", s.suscriptores("Sala1/dht11") == [])

# Desconexión
lista = s.suscriptores("sala1/dht11")
revisar("eliminar_cliente devuelve cuántas quitó", s.eliminar_cliente("eco") == 1)
revisar("El cliente ya no recibe",                 "eco" not in s.suscriptores("sala1/dht11"))
revisar("Los demás siguen suscritos",              s.suscriptores("sala1/dht11") == ["sub1"])
revisar("La lista entregada antes es una copia",   sorted(lista) == ["eco", "sub1"])
s.eliminar_cliente("pub")
revisar("Tópico sin nadie desaparece",             "sala1/dht11/eco" not in s.topics())
revisar("Eliminar un cliente desconocido → 0",     s.eliminar_cliente("fantasma") == 0)

# H1 · Client ID duplicado: la sesión nueva empieza limpia y la vieja no borra nada
s = Suscripciones()
s.suscribir("mismo", "prueba")                     # A se suscribe
s.eliminar_cliente("mismo")                        # B hace CONNECT: Clean Session borra lo de A
s.suscribir("mismo", "otro")                       # B se suscribe a lo suyo
# A termina: eliminar_si_es devuelve False → NO se llama eliminar_cliente
revisar("H1: B empieza sin las suscripciones de A", s.filtros_de("mismo") == ["otro"])
revisar("H1: A no recibe nada en su tópico viejo",  s.suscriptores("prueba") == [])

print(f"\n{sum(resultados)} de {len(resultados)} pruebas OK")