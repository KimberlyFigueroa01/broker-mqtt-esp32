# Broker MQTT 3.1.1 (subconjunto) — versión sin seguridad

Broker MQTT escrito desde cero en Python (`asyncio`, sin dependencias externas),
desarrollado para el semillero de investigación de la UPTC Seccional Sogamoso.

Esta es la **versión base, sin seguridad** (sin TLS, sin autenticación, sin ACL).
Sirve como línea base para demostrar ataques y medir el costo de los mecanismos de
seguridad en dispositivos ESP32, comparándolo con Mosquitto.

## Qué implementa

| Paquete | Comportamiento |
|---|---|
| CONNECT / CONNACK | Valida nombre `MQTT`, nivel 4 y bit reservado; Client ID vacío → ID automático `auto-…` |
| SUBSCRIBE / SUBACK | Concede QoS 0; filtros con comodines (`+`, `#`) → `0x80` |
| PUBLISH (QoS 0) | Reenvío a los suscriptores del tópico exacto |
| PINGREQ / PINGRESP | — |
| DISCONNECT | Cierre limpio |
| Keep Alive | Cierre a 1,5 × Keep Alive; 30 s de gracia para recibir el CONNECT |

Todo paquete que viole MQTT 3.1.1 o esté fuera del alcance cierra la conexión y
deja registrado el motivo. El detalle está en [`docs/alcance.md`](docs/alcance.md).

## Requisitos

- Python 3.14 (ver versiones exactas en [`docs/entorno.md`](docs/entorno.md))
- Ninguna biblioteca externa

## Cómo ejecutarlo

Desde la raíz del repositorio:

```powershell
python -m broker                          # 0.0.0.0:1883, logs INFO
python -m broker --log DEBUG              # detalle de cada paquete
python -m broker --log WARNING            # solo anomalías (usar al medir)
python -m broker --host 127.0.0.1 --port 1884
python -m broker --help
```

Se detiene con `Ctrl+C`. Si el puerto está ocupado (por ejemplo, por el servicio
de Mosquitto), el broker lo indica y termina con código 1.

Prueba rápida con los clientes de Mosquitto:

```powershell
mosquitto_sub -h <IP> -t prueba -i sub1 -V mqttv311 -d
mosquitto_pub -h <IP> -t prueba -i pub1 -m hola -V mqttv311 -d
```

## Arquitectura

```
broker/
├── __main__.py        Punto de entrada: argumentos y logs        (python -m broker)
├── servidor.py        Broker: crea las piezas compartidas y una sesión por conexión
├── sesion.py          SesionCliente: vida completa de una conexión y Keep Alive
├── protocolo.py       Codec MQTT: leer, validar y construir paquetes (único que sabe de bytes)
├── clientes.py        RegistroClientes: Client ID → sesión
├── suscripciones.py   Suscripciones: tópico ↔ clientes
├── enrutador.py       Enrutador: entrega de PUBLISH
└── motivos.py         Catálogo de motivos de desconexión
```

| Módulo | No hace |
|---|---|
| `protocolo` | No guarda estado, no escribe en la red, no registra logs |
| `clientes`, `suscripciones` | No cierran conexiones ni envían nada |
| `enrutador` | No lee ni valida paquetes; pide a cada sesión que envíe |

Las violaciones del protocolo se señalan con la excepción `ErrorProtocolo`, que la
sesión atrapa en un solo lugar para cerrar la conexión y registrar el motivo.

## Pruebas

```powershell
python pruebas\correr_todo.py
```

Corre las pruebas unitarias y de integración (`pruebas/test_*.py`). Además, los
scripts de `pruebas/` aceptan la IP del broker como argumento, para probarlo en la red:

| Script | Qué comprueba |
|---|---|
| `connect_invalidos.py <IP>` | CONNECT inválidos (nombre, nivel, bit reservado, truncado, repetido) |
| `paquetes_invalidos.py <IP>` | Flags, tipos y paquetes SUBSCRIBE/PUBLISH inválidos o fuera de alcance |
| `publish_sin_connect.py <IP>` | PUBLISH sin CONNECT previo |
| `cliente_id_duplicado.py <IP>` | Suplantación de Client ID (usar junto a `mosquitto_sub -i cliente1`) |
| `medir_logs.py <IP>` | Costo de los logs en el reenvío de mensajes |

## Versiones

| Etiqueta | Descripción |
|---|---|
| `v0.1-monolito` | Un solo archivo (`broker/broker.py`), hallazgos H1–H13 corregidos |
| `v0.2-clases` | Misma funcionalidad, organizada en clases y módulos |
