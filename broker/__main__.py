"""
__main__.py — Punto de entrada del broker.

Se ejecuta con:   python -m broker [--host H] [--port P] [--log NIVEL]

Lee los argumentos, configura los logs y arranca el Broker.
"""
import argparse
import asyncio
import logging
import sys

from .servidor import Broker

log = logging.getLogger("broker")


def leer_argumentos(argv=None):
    parser = argparse.ArgumentParser(
        prog="python -m broker",
        description="Broker MQTT 3.1.1 (subconjunto, sin seguridad)",
    )
    parser.add_argument("--host", default="0.0.0.0",
                        help="interfaz donde escuchar (por defecto: todas)")
    parser.add_argument("--port", type=int, default=1883,
                        help="puerto TCP (por defecto: 1883)")
    parser.add_argument("--log", choices=["DEBUG", "INFO", "WARNING"], default="INFO",
                        help="nivel de log (para medir: WARNING)")
    return parser.parse_args(argv)


def configurar_logs(nivel):
    logging.basicConfig(
        level=nivel,
        format="%(asctime)s.%(msecs)03d %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )


def main(argv=None):
    args = leer_argumentos(argv)
    configurar_logs(args.log)
    try:
        asyncio.run(Broker().ejecutar(args.host, args.port))
    except KeyboardInterrupt:
        log.info("[*] Broker detenido (Ctrl+C)")
    except OSError as e:
        log.error("[!] No se pudo abrir %s:%s — %s", args.host, args.port, e)
        log.error("    ¿Está ocupado el puerto? (Mosquitto u otra instancia del broker)")
        sys.exit(1)


if __name__ == "__main__":
    main()