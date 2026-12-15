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