"""Analizador: compara cada viaje real con su simulación y guarda los avisos.

    python -m backend.analizador

Revisa cada pocos segundos si hay viajes nuevos o con datos que llegaron tarde.
Si muere, al volver los encuentra pendientes: el trabajo hecho es lo que hay en
la tabla `comparaciones`, no una lista en memoria.
"""
import argparse
import logging
import signal
import threading
from collections import defaultdict
from datetime import timedelta

import psycopg2
from psycopg2.extras import Json

from backend.db.session import ANALISTA, PoolConexiones, conectar
from backend.salud import Latido
from gemelo.alinear import comparar
from gemelo.anomalias import VIAJES_RUEDA, detectar

logger = logging.getLogger(__name__)

SUFIJO = "-sim"
REPOSO = 5.0  # s sin eventos nuevos para dar un viaje por completo
CADA = 5.0
MARGEN = timedelta(minutes=5)


class Analizador:
    def __init__(self, pool: PoolConexiones | None = None, reposo: float = REPOSO, horas: float = 24):
        self._pool = pool or PoolConexiones(abrir=lambda: conectar(ANALISTA), size=1)
        self._reposo = reposo
        self._horas = horas

    def pendientes(self, cursor) -> list[tuple]:
        """Viajes con los dos lados, en reposo, y con datos que aún no se analizaron."""
        cursor.execute("""
            SELECT device_id, payload->>'replay', payload->>'recording', min(timestamp), max(timestamp),
                   max(persisted_at), max(persisted_at) < clock_timestamp() - make_interval(secs => %s)
            FROM events
            WHERE signal_type = 'vehicle_dynamics' AND persisted_at > now() - make_interval(secs => %s)
              AND payload ? 'replay' AND payload ? 'recording'
            GROUP BY 1, 2, 3
        """, (self._reposo, self._horas * 3600))
        lados = {fila[:3]: fila[3:] for fila in cursor.fetchall()}
        cursor.execute("SELECT device_id, replay, recording, datos_hasta FROM comparaciones")
        analizados = {fila[:3]: fila[3] for fila in cursor.fetchall()}
        viajes = []
        for (device_id, replay, recording), real in lados.items():
            simulado = lados.get((device_id + SUFIJO, replay, recording))
            if simulado is None or not (real[3] and simulado[3]):
                continue
            hasta = max(real[2], simulado[2])
            anterior = analizados.get((device_id, replay, recording))
            if anterior is None or hasta > anterior:
                viajes.append((device_id, replay, recording, min(real[0], simulado[0]), max(real[1], simulado[1]), hasta))
        # En orden: el aviso de rueda baja mira los viajes anteriores.
        return sorted(viajes, key=lambda v: (v[0], v[1], v[3]))

    def ejecutar_una_vez(self) -> int:
        with self._pool.conexion() as conn, conn.cursor() as cursor:
            viajes = self.pendientes(cursor)
        for viaje in viajes:
            # Una transacción por viaje: un fallo no deshace los anteriores.
            with self._pool.conexion() as conn, conn.cursor() as cursor:
                self._analizar(cursor, *viaje)
        return len(viajes)

    def _analizar(self, cursor, device_id, replay, recording, desde, hasta, datos_hasta) -> None:
        cursor.execute("""
            SELECT device_id, event_id::text, timestamp, payload FROM events
            WHERE device_id IN (%s, %s) AND timestamp BETWEEN %s AND %s AND signal_type = 'vehicle_dynamics'
              AND payload->>'replay' = %s AND payload->>'recording' = %s
        """, (device_id, device_id + SUFIJO, desde - MARGEN, hasta + MARGEN, replay, recording))
        eventos = defaultdict(list)
        for d, event_id, timestamp, payload in cursor.fetchall():
            eventos[d].append({"event_id": event_id, "timestamp": timestamp.isoformat(), "payload": payload})
        try:
            resultado = comparar(eventos[device_id], eventos[device_id + SUFIJO], desde.timestamp())
            avisos = detectar(resultado, self._ruedas_previas(cursor, device_id, replay, desde))
        except (ValueError, KeyError, TypeError, ArithmeticError, IndexError) as e:
            # Datos con una forma inesperada: se anota, para no repetirlo sin fin
            # ni impedir que se analicen los demás viajes.
            logger.exception("No se pudo analizar %s %s", device_id, recording)
            resultado, avisos = {"error": type(e).__name__}, [{"tipo": "no_analizable"}]
        cursor.execute("""
            INSERT INTO comparaciones (device_id, replay, recording, inicio, resultado, avisos, datos_hasta)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (device_id, replay, recording) DO UPDATE SET
                inicio = EXCLUDED.inicio, resultado = EXCLUDED.resultado, avisos = EXCLUDED.avisos,
                datos_hasta = EXCLUDED.datos_hasta, analizado_at = now()
        """, (device_id, replay, recording, desde, Json(resultado), Json(avisos), datos_hasta))
        if avisos:
            # INFO: el problema es del coche, no de este proceso.
            logger.info("%s %s: %s", device_id, recording, ", ".join(a["tipo"] for a in avisos))

    @staticmethod
    def _ruedas_previas(cursor, device_id, replay, desde) -> list[dict]:
        cursor.execute("""
            SELECT resultado->'ruedas_desvio_pct' FROM comparaciones
            WHERE device_id = %s AND replay = %s AND inicio < %s
              AND jsonb_typeof(resultado->'ruedas_desvio_pct') = 'object'
            ORDER BY inicio DESC LIMIT %s
        """, (device_id, replay, desde, VIAJES_RUEDA - 1))
        return [fila[0] for fila in cursor.fetchall()]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--horas", type=float, default=24, help="cuánto atrás buscar datos recién llegados")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parar = threading.Event()
    for s in (signal.SIGTERM, signal.SIGINT):
        signal.signal(s, lambda *_: parar.set())
    analizador = Analizador(horas=args.horas)
    latido = Latido("analizador", ANALISTA).iniciar()
    logger.info("Buscando viajes")
    while not parar.is_set():
        try:
            n = analizador.ejecutar_una_vez()
            if n:
                logger.info("%d viajes analizados", n)
        except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
            logger.warning("Postgres no disponible (%s); se reintenta", type(e).__name__)
        parar.wait(CADA)
    latido.detener()


if __name__ == "__main__":
    main()
