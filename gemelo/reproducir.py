"""Reproduce una grabación real y la simulada, como dos dispositivos distintos.

    ATLAS_CLAVE_REAL=… ATLAS_CLAVE_SIMULADO=… \\
        python -m gemelo.reproducir --coche A --grabaciones 'VehicleA_calm_0001'

Cada una pasa por su cola SQLite, la API, Redpanda y el consumidor, como la
telemetría de cualquier dispositivo.

Una reproducción se identifica por el instante en que empieza. Repetir la orden
con el mismo `--inicio` genera los mismos identificadores: lo ya enviado se
reconoce como duplicado. Sin `--inicio`, son datos nuevos.
"""
import argparse
import os
import sqlite3
import time
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import numpy as np

from edge.queue.local_queue import LocalQueue
from edge.sync.sync_worker import SyncWorker
from gemelo.dataset import DATOS, DT, grabaciones, leer
from gemelo.simulador import cargar, entradas, simular
from shared.telemetry_event import SignalType, SourceType, TelemetryEvent

MUESTRAS = 100  # un evento por segundo


def ventanas(senales: dict, grabacion: str, device_id: str, fuente: SourceType, inicio: float,
             desde: float = 0.0, primera: int = 1, desfase: float = 0.0, deriva: float = 0.0) -> Iterator[TelemetryEvent]:
    """Trocea una grabación en eventos de un segundo.

    `inicio` identifica la reproducción y `desde` es el segundo de ella en que
    empieza esta grabación. `desfase` (s) y `deriva` (s por s) estropean el reloj
    del dispositivo a propósito, para probar la alineación.
    """
    reproduccion = datetime.fromtimestamp(inicio, timezone.utc).isoformat()
    total = len(next(iter(senales.values())))
    for n, i in enumerate(range(0, total, MUESTRAS)):
        segundo = desde + i * DT
        yield TelemetryEvent(
            event_id=uuid5(NAMESPACE_URL, f"atlas/{device_id}/{reproduccion}/{grabacion}/{n}"),
            device_id=device_id,
            sequence_number=primera + n,
            timestamp=inicio + segundo * (1 + deriva) + desfase,
            signal_type=SignalType.VEHICLE_DYNAMICS,
            source_type=fuente,
            payload={
                "replay": reproduccion,
                "recording": grabacion,
                "dt": DT,
                "signals": {s: np.round(v[i:i + MUESTRAS], 4).tolist() for s, v in senales.items()},
            },
        )


def gemelo(senales: dict, parametros) -> dict:
    """Lo que habría medido el coche simulado con el mismo volante y velocidad.

    Incluye el volante que recibió: al ser el mismo en los dos, sirve para comparar
    sus relojes sin mirar cómo respondió cada uno.
    """
    volante, velocidad = entradas(senales)
    return {"steering_deg": volante, **simular(volante, velocidad, parametros)}


def encolar(cola: LocalQueue, eventos) -> None:
    for evento in eventos:
        try:
            cola.enqueue(evento)
        except sqlite3.IntegrityError:
            pass  # ya estaba, de un intento anterior de la misma reproducción


def _instante(texto: str) -> float:
    fecha = datetime.fromisoformat(texto)
    if fecha.tzinfo is None:
        raise argparse.ArgumentTypeError("falta la zona horaria, p. ej. 2027-01-04T10:00:00+00:00")
    return fecha.timestamp()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--coche", required=True, help="parámetros del simulador: A, B o D")
    parser.add_argument("--grabaciones", required=True, help="patrón, p. ej. 'VehicleA_calm_000[1-3]'")
    parser.add_argument("--dispositivo", help="por defecto coche-<coche>; el simulado añade -sim")
    parser.add_argument("--inicio", type=_instante, help="repite una reproducción anterior")
    parser.add_argument("--url", default="http://localhost:8001")
    parser.add_argument("--desfase-ms", type=float, default=0, help="adelanta el reloj del coche real")
    parser.add_argument("--deriva-ppm", type=float, default=0, help="acelera el reloj del coche real")
    args = parser.parse_args()

    rutas = grabaciones(args.grabaciones)
    if not rutas:
        parser.error(f"ninguna grabación encaja con {args.grabaciones!r}. ¿Falta `python -m gemelo.dataset`?")
    parametros = cargar(args.coche)
    viajes = [(r.stem, leer(r)) for r in rutas]
    duraciones = [len(s["steering_deg"]) * DT for _, s in viajes]
    # Por defecto termina ahora: los eventos no llevan fechas futuras.
    inicio = args.inicio or time.time() - sum(duraciones)
    real = args.dispositivo or f"coche-{args.coche.lower()}"

    trabajadores = []
    for device_id, variable, fuente in ((real, "ATLAS_CLAVE_REAL", SourceType.REPLAY),
                                        (f"{real}-sim", "ATLAS_CLAVE_SIMULADO", SourceType.SIMULATED)):
        cola = LocalQueue(str(Path(os.getenv("ATLAS_COLAS", DATOS.parent)) / f"cola-{device_id}.db"))
        desde, primera = 0.0, 1
        for (grabacion, senales), duracion in zip(viajes, duraciones):
            es_real = fuente is SourceType.REPLAY
            eventos = list(ventanas(
                senales if es_real else gemelo(senales, parametros), grabacion, device_id, fuente, inicio, desde, primera,
                desfase=args.desfase_ms / 1000 if es_real else 0, deriva=args.deriva_ppm / 1e6 if es_real else 0))
            encolar(cola, eventos)
            desde, primera = desde + duracion, primera + len(eventos)
        trabajadores.append((cola, SyncWorker(cola, args.url, os.environ[variable])))

    print(f"Reproduciendo {len(viajes)} grabaciones, {sum(duraciones):.0f} s. Inicio:\n"
          f"{datetime.fromtimestamp(inicio, timezone.utc).isoformat()}")
    while any(cola.contar_pendientes() for cola, _ in trabajadores):
        for cola, trabajador in trabajadores:
            trabajador.sync_once()
            if trabajador.motivo_pausa:
                raise SystemExit(f"{trabajador.motivo_pausa}. Los eventos siguen en {cola.db_path}")
        time.sleep(0.05)
    print("Enviada")


if __name__ == "__main__":
    main()
