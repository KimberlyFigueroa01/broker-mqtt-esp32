# Entorno experimental

| Componente | Versión | Cómo se verificó |
|---|---|---|
| Sistema operativo (Acer) | Windows __ (build __) | `winver` |
| Python | 3.14.11 | `python --version` |
| Mosquitto | 2.1.0 | `mosquitto -h` |
| MicroPython (2× Heltec WiFi LoRa 32 V2) | v1.29.0, firmware ESP32_GENERIC | `import sys; sys.version` en Thonny |
| Protocolo | MQTT 3.1.1 | — |

## Red
- IP del Acer: ______ (reservada en el router)
- Puerto sin seguridad: 1883/TCP (regla de firewall "MQTT 1883", perfil Privado)
- Servicio de Mosquitto: inicio Manual; se lanza con `-c mosquitto/<config>.conf`

## Regla de medición
- Broker propio: `python -m broker --host 0.0.0.0 --port 1883 --log WARNING` (desde la raíz del repositorio; v0.2-clases)
- Mosquitto: `mosquitto -c mosquitto/<config>.conf` (sin `-v`)
- Motivo: los logs por paquete se ejecutan en el mismo hilo que atiende los paquetes y suman latencia (ver pruebas/medir_logs.py).