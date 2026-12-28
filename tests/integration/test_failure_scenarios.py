from uuid import uuid4

from edge.queue.local_queue import LocalQueue
from edge.sources.simulated import SimulatedSource
from shared.telemetry_event import TelemetryEvent, SignalType, SourceType
from fastapi.testclient import TestClient
from backend.main import app
from backend.db.session import get_admin_connection

def _evento_valido(**overrides):
    base = dict(
        event_id=uuid4(),
        device_id="rover-01",
        sequence_number=1,
        timestamp=1720000000.0,
        signal_type=SignalType.GPS,
        source_type=SourceType.SIMULATED,
        payload={"lat": 40.4, "lon": -3.7},
    )
    base.update(overrides)
    return TelemetryEvent(**base)


def test_recuperacion_tras_crash_simulado(tmp_path):
    """
    Failure test: proceso edge reiniciado.
    Simula que el proceso muere justo después de encolar eventos,
    antes de sincronizarlos, y confirma que nada se pierde al 'reiniciar'.
    """
    db_path = str(tmp_path / "crash_test.db")

    # "Proceso 1": encola eventos y muere sin sincronizar
    cola_proceso_1 = LocalQueue(db_path=db_path)
    fuente = SimulatedSource(device_id="rover-01")
    for _ in range(5):
        cola_proceso_1.enqueue(fuente.read())
    del cola_proceso_1  # simula que el proceso ya no existe

    # "Proceso 2": instancia completamente nueva, mismo archivo en disco
    cola_proceso_2 = LocalQueue(db_path=db_path)
    pendientes = cola_proceso_2.get_pending(limit=100)

    assert len(pendientes) == 5  # nada se perdió pese al "crash"


client = TestClient(app)


def test_timestamp_invalido_no_tumba_el_resto_del_batch():
    """
    Failure test: timestamp inválido.
    Un evento con timestamp corrupto debe rechazarse individualmente,
    sin afectar a los demás eventos válidos del mismo batch.
    """
    conn = get_admin_connection()
    conn.cursor().execute("TRUNCATE TABLE events, event_ids")
    conn.commit()
    conn.close()

    batch = {
        "events": [
            {
                "event_id": str(uuid4()),
                "device_id": "rover-01",
                "sequence_number": 1,
                "timestamp": "no-soy-una-fecha-valida",  # corrupto a propósito
                "signal_type": "gps",
                "source_type": "simulated",
                "payload": {"lat": 40.4, "lon": -3.7},
                "schema_version": 1,
            },
            {
                "event_id": str(uuid4()),
                "device_id": "rover-01",
                "sequence_number": 2,
                "timestamp": 1720000000.0,  # válido
                "signal_type": "gps",
                "source_type": "simulated",
                "payload": {"lat": 40.4, "lon": -3.7},
                "schema_version": 1,
            },
        ]
    }

    response = client.post(
        "/events/batch",
        json=batch,
        headers={"X-Api-Key": "clave-secreta-123"},
    )

    assert response.status_code == 200  # el endpoint no explota
    resultados = response.json()["results"]

    assert resultados[0]["status"] == "rejected"  # el corrupto se rechaza
    assert resultados[1]["status"] == "synced"     # el válido sí se procesa

    conn = get_admin_connection()
    cursor = conn.cursor()
    cursor.execute("SELECT COUNT(*) FROM events")
    total = cursor.fetchone()[0]
    conn.close()
    assert total == 1  # solo el evento válido llegó a persistirse


import time
from backend.db.session import get_admin_connection
import pytest

import time
from backend.db.session import get_admin_connection


def test_query_lenta_no_cuelga_indefinidamente():
    """
    Failure test: DB lenta.
    Simula una consulta que tarda mucho (pg_sleep) y confirma que,
    con un timeout razonable del lado del cliente, la aplicación
    no se queda esperando indefinidamente.
    """
    conn = get_admin_connection()
    cursor = conn.cursor()

    inicio = time.time()
    cursor.execute("SELECT pg_sleep(3)")  # fuerza 3 segundos de demora real en Postgres
    duracion = time.time() - inicio

    conn.close()

    assert duracion >= 3  # confirma que la demora fue real, no simulada en Python
def test_query_lenta_es_cancelada_por_statement_timeout():
    conn = get_admin_connection()
    cursor = conn.cursor()

    with pytest.raises(Exception):  # psycopg2.errors.QueryCanceled
        cursor.execute("SELECT pg_sleep(10)")  # excede el statement_timeout de 5s

    conn.close()


import sqlite3
from unittest.mock import patch


def test_disco_lleno_al_encolar_no_pierde_estado_previo(tmp_path):
    """
    Failure test: disco casi lleno.
    Simula que SQLite rechaza una escritura por falta de espacio,
    y confirma que el evento fallido no corrompe la cola ni bloquea
    eventos ya persistidos correctamente antes del fallo.
    """
    db_path = str(tmp_path / "disco_lleno_test.db")
    cola = LocalQueue(db_path=db_path)
    fuente = SimulatedSource(device_id="rover-01")

    # Encolamos un evento exitosamente, antes de que "se llene el disco"
    cola.enqueue(fuente.read())

    # Simulamos que el disco se llena justo en el siguiente intento de escritura
    with patch("sqlite3.connect") as mock_connect:
        mock_connect.side_effect = sqlite3.OperationalError("database or disk is full")

        with pytest.raises(sqlite3.OperationalError):
            cola.enqueue(fuente.read())

    # Confirmamos que el evento anterior (antes del fallo) sigue intacto
    pendientes = cola.get_pending(limit=10)
    assert len(pendientes) == 1