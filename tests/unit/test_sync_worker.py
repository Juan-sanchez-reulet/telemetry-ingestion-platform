from unittest.mock import patch, MagicMock
from uuid import uuid4
import pytest
import requests
from edge.queue.local_queue import LocalQueue
from edge.sync.sync_worker import SyncWorker
from shared.telemetry_event import TelemetryEvent, SignalType, SourceType


@pytest.fixture
def cola(tmp_path):
    db_path = tmp_path / "test_queue.db"
    return LocalQueue(db_path=str(db_path))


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


def test_sync_once_marca_synced_y_failed_segun_respuesta(cola):
    evento1 = _evento_valido(sequence_number=1)
    evento2 = _evento_valido(sequence_number=2)
    cola.enqueue(evento1)
    cola.enqueue(evento2)

    worker = SyncWorker(queue=cola, backend_url="http://fake-backend", api_key="clave-de-prueba")

    respuesta_falsa = MagicMock()
    respuesta_falsa.status_code = 200
    respuesta_falsa.json.return_value = {
        "results": [
            {"event_id": str(evento1.event_id), "status": "synced"},
            {"event_id": str(evento2.event_id), "status": "rejected", "error": "payload inválido"},
        ]
    }

    with patch("requests.post", return_value=respuesta_falsa):
        worker.sync_once()

    pendientes = cola.get_pending(limit=10)
    assert len(pendientes) == 0

    import sqlite3
    conn = sqlite3.connect(cola.db_path)
    estados = dict(conn.execute("SELECT event_id, status FROM events").fetchall())
    conn.close()
    assert estados[str(evento1.event_id)] == "synced"
    # Un evento inválido no se arregla reintentando: se conserva, pero en estado terminal.
    assert estados[str(evento2.event_id)] == "permanently_failed"


def test_sync_once_marca_failed_todos_si_falla_la_red(cola):
    evento1 = _evento_valido(sequence_number=1)
    evento2 = _evento_valido(sequence_number=2)
    cola.enqueue(evento1)
    cola.enqueue(evento2)

    worker = SyncWorker(queue=cola, backend_url="http://fake-backend", api_key="clave-de-prueba")

    with patch("requests.post", side_effect=requests.exceptions.Timeout("tiempo agotado")):
        worker.sync_once()

    pendientes = cola.get_pending(limit=10)
    assert len(pendientes) == 0  # ambos marcados failed, backoff aún no cumplido

    # Verificamos explícitamente que AMBOS quedaron en failed, no solo que "no están pendientes"
    import sqlite3
    conn = sqlite3.connect(cola.db_path)
    filas = conn.execute("SELECT status FROM events").fetchall()
    conn.close()
    assert all(status == "failed" for (status,) in filas)

def test_sync_once_marca_failed_todos_si_backend_responde_500(cola):
    evento = _evento_valido()
    cola.enqueue(evento)

    worker = SyncWorker(queue=cola, backend_url="http://fake-backend", api_key="clave-de-prueba")

    respuesta_falsa = MagicMock()
    respuesta_falsa.status_code = 500

    with patch("requests.post", return_value=respuesta_falsa):
        worker.sync_once()

    import sqlite3
    conn = sqlite3.connect(cola.db_path)
    fila = conn.execute("SELECT status FROM events WHERE event_id = ?", (str(evento.event_id),)).fetchone()
    conn.close()
    assert fila[0] == "failed"

def test_sync_once_no_hace_nada_si_no_hay_pendientes(cola):
    worker = SyncWorker(queue=cola, backend_url="http://fake-backend", api_key="clave-de-prueba")

    with patch("requests.post") as mock_post:
        worker.sync_once()
        mock_post.assert_not_called()

def test_sync_once_marca_permanently_failed_si_api_key_invalida(cola):
    evento = _evento_valido()
    cola.enqueue(evento)

    worker = SyncWorker(queue=cola, backend_url="http://fake-backend", api_key="clave-incorrecta")

    respuesta_falsa = MagicMock()
    respuesta_falsa.status_code = 401

    with patch("requests.post", return_value=respuesta_falsa):
        worker.sync_once()

    import sqlite3
    conn = sqlite3.connect(cola.db_path)
    fila = conn.execute(
        "SELECT status FROM events WHERE event_id = ?", (str(evento.event_id),)
    ).fetchone()
    conn.close()
    assert fila[0] == "permanently_failed"

    # Un fallo de auth nunca se resuelve reintentando: no debe reaparecer en
    # get_pending() sin importar cuánto tiempo pase.
    assert cola.get_pending(limit=10) == []


def test_sync_once_marca_permanently_failed_si_batch_es_rechazado_422(cola):
    evento = _evento_valido()
    cola.enqueue(evento)

    worker = SyncWorker(queue=cola, backend_url="http://fake-backend", api_key="clave-de-prueba")

    respuesta_falsa = MagicMock()
    respuesta_falsa.status_code = 422

    with patch("requests.post", return_value=respuesta_falsa):
        worker.sync_once()

    import sqlite3
    conn = sqlite3.connect(cola.db_path)
    fila = conn.execute(
        "SELECT status FROM events WHERE event_id = ?", (str(evento.event_id),)
    ).fetchone()
    conn.close()
    assert fila[0] == "permanently_failed"


def test_sync_once_marca_synced_si_backend_dice_duplicate(cola):
    evento = _evento_valido()
    cola.enqueue(evento)

    worker = SyncWorker(queue=cola, backend_url="http://fake-backend", api_key="clave-de-prueba")

    respuesta_falsa = MagicMock()
    respuesta_falsa.status_code = 200
    respuesta_falsa.json.return_value = {
        "results": [
            {"event_id": str(evento.event_id), "status": "duplicate"},
        ]
    }

    with patch("requests.post", return_value=respuesta_falsa):
        worker.sync_once()

    pendientes = cola.get_pending(limit=10)
    assert len(pendientes) == 0  # duplicate se trata como synced, sale de la cola