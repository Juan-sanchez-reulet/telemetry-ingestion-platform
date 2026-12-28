import sqlite3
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


@pytest.fixture(autouse=True)
def identidad():
    """Por defecto, la clave es la del dispositivo de los eventos."""
    with patch("requests.get", return_value=_identidad("rover-01")) as mock_get:
        yield mock_get


def _identidad(device_id, status_code=200, role="dispositivo"):
    respuesta = MagicMock(status_code=status_code)
    respuesta.json.return_value = {"role": role, "id": device_id}
    return respuesta


def _respuesta(status_code, *resultados):
    respuesta = MagicMock(status_code=status_code)
    respuesta.json.return_value = {"results": list(resultados)}
    return respuesta


def _aceptar(url, json, **_kwargs):
    return _respuesta(202, *({"event_id": e["event_id"], "status": "accepted"} for e in json["events"]))


def _estados(cola):
    conn = sqlite3.connect(cola.db_path)
    filas = conn.execute("SELECT status, retry_count FROM events ORDER BY created_at, rowid").fetchall()
    conn.close()
    return filas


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

    conn = sqlite3.connect(cola.db_path)
    fila = conn.execute("SELECT status FROM events WHERE event_id = ?", (str(evento.event_id),)).fetchone()
    conn.close()
    assert fila[0] == "failed"

def test_sync_once_no_hace_nada_si_no_hay_pendientes(cola):
    worker = SyncWorker(queue=cola, backend_url="http://fake-backend", api_key="clave-de-prueba")

    with patch("requests.post") as mock_post:
        worker.sync_once()
        mock_post.assert_not_called()

def test_clave_invalida_pausa_y_se_reanuda_sola_al_corregirla(cola, identidad):
    eventos = [_evento_valido(sequence_number=n) for n in range(1, 4)]
    for evento in eventos:
        cola.enqueue(evento)
    claves = ["mala"]
    worker = SyncWorker(cola, "http://fake-backend", api_key=lambda: claves[-1])

    identidad.return_value = _identidad(None, 401)
    with patch("requests.post") as post:
        for _ in range(5):
            worker.sync_once()
        post.assert_not_called()
    assert identidad.call_count == 1  # la pausa evita insistir con la misma clave
    assert worker.motivo_pausa
    assert _estados(cola) == [("pending", 0)] * 3  # intactos: ni descartados ni penalizados

    claves.append("buena")  # sin reiniciar y sin agotar la pausa
    identidad.return_value = _identidad("rover-01")
    with patch("requests.post", side_effect=_aceptar) as post:
        worker.sync_once()
    enviados = [e["event_id"] for e in post.call_args.kwargs["json"]["events"]]
    assert enviados == [str(e.event_id) for e in eventos]  # mismos identificadores y orden
    assert worker.motivo_pausa is None
    assert _estados(cola) == [("synced", 0)] * 3


def test_misma_clave_se_reanuda_si_se_da_de_alta_en_el_servidor(cola, identidad):
    cola.enqueue(_evento_valido())
    worker = SyncWorker(cola, "http://fake-backend", api_key="clave")
    worker.PAUSA_INICIAL = worker._pausa = 0.0
    identidad.return_value = _identidad(None, 401)
    worker.sync_once()
    identidad.return_value = _identidad("rover-01")
    with patch("requests.post", side_effect=_aceptar):
        worker.sync_once()
    assert _estados(cola) == [("synced", 0)]


@pytest.mark.parametrize("quien, rol", [("otro-rover", "dispositivo"), ("rover-01", "operador")])
def test_clave_valida_pero_de_otro_no_envia_nada(cola, identidad, quien, rol):
    cola.enqueue(_evento_valido())
    identidad.return_value = _identidad(quien, role=rol)
    worker = SyncWorker(cola, "http://fake-backend", api_key="clave-de-otro")
    with patch("requests.post") as post:
        worker.sync_once()
        post.assert_not_called()
    assert quien in worker.motivo_pausa
    assert _estados(cola) == [("pending", 0)]


@pytest.mark.parametrize("codigo", [401, 403])
def test_clave_revocada_despues_de_verificarla(cola, codigo):
    cola.enqueue(_evento_valido())
    worker = SyncWorker(cola, "http://fake-backend", api_key="clave")
    with patch("requests.post", return_value=_respuesta(codigo)):
        worker.sync_once()
    assert worker.motivo_pausa
    assert _estados(cola) == [("pending", 0)]


def test_sin_red_al_comprobar_la_clave_se_espera_sin_dar_por_mala_la_clave(cola, identidad):
    cola.enqueue(_evento_valido())
    identidad.side_effect = requests.exceptions.ConnectionError()
    worker = SyncWorker(cola, "http://fake-backend", api_key="clave")
    for _ in range(3):
        worker.sync_once()
    assert identidad.call_count == 1
    assert worker.motivo_pausa is None
    assert _estados(cola) == [("pending", 0)]


def test_la_clave_se_comprueba_una_sola_vez(cola, identidad):
    worker = SyncWorker(cola, "http://fake-backend", api_key="clave")
    with patch("requests.post", side_effect=_aceptar):
        for n in range(1, 4):
            cola.enqueue(_evento_valido(sequence_number=n))
            worker.sync_once()
    assert identidad.call_count == 1
    assert _estados(cola) == [("synced", 0)] * 3


def test_sync_once_marca_permanently_failed_si_batch_es_rechazado_422(cola):
    evento = _evento_valido()
    cola.enqueue(evento)

    worker = SyncWorker(queue=cola, backend_url="http://fake-backend", api_key="clave-de-prueba")

    respuesta_falsa = MagicMock()
    respuesta_falsa.status_code = 422

    with patch("requests.post", return_value=respuesta_falsa):
        worker.sync_once()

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
