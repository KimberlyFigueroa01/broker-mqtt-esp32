# Alcance del broker (MQTT 3.1.1, subconjunto)

| Funcionalidad | Estado | Comportamiento ante el cliente |
|---|---|---|
| CONNECT / CONNACK | Implementado | Valida nombre, nivel 4, bit reservado; ID vacío → auto-ID |
| SUBSCRIBE / SUBACK | Implementado | Concede QoS 0; filtros con comodín → 0x80 |
| PUBLISH QoS 0 | Implementado | Reenvío a suscriptores con tópico exacto |
| PINGREQ / PINGRESP | Implementado | — |
| DISCONNECT | Implementado | — |
| Keep Alive | Implementado | Cierre a 1,5 × Keep Alive |
| Comodines (+, #) | Fuera de alcance | SUBACK 0x80 |
| PUBLISH QoS 1 / 2 | Fuera de alcance | Cierre (qos_no_soportado) |
| Mensajes retenidos | Fuera de alcance | Cierre (retain_no_soportado) |
| UNSUBSCRIBE | Fuera de alcance | Cierre (tipo_no_soportado) |
| MQTT 3.1 y MQTT 5 | Fuera de alcance | 3.1: cierre sin CONNACK · 5: CONNACK 0x01 |
| Sesiones persistentes / Last Will | Fuera de alcance | Se ignoran |
| Autenticación, ACL, TLS | Repositorio con seguridad | — |