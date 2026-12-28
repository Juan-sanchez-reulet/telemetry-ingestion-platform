import pytest
from fastapi.testclient import TestClient
from uuid import uuid4

from backend.main import app, limiter

client = TestClient(app)

API_KEY_ROVER_01 = "clave-secreta-123"
HEADERS_AUTH = {"X-Api-Key": API_KEY_ROVER_01}


@pytest.fixture(autouse=True)
def limpiar(base_limpia):
    limiter.reset()


def _evento_dict(event_id="11111111-1111-1111-1111-111111111111", sequence_number=1):
    return {
        "event_id": event_id,
        "device_id": "rover-01",
        "sequence_number": sequence_number,
        "timestamp": 1785090840.0,
        "signal_type": "gps",
        "source_type": "simulated",
        "payload": {"lat": 40.4, "lon": -3.7},
        "schema_version": 1,
    }


def test_post_batch_acepta_y_el_consumidor_inserta(drenar):
    response = client.post("/events/batch", json={"events": [_evento_dict()]}, headers=HEADERS_AUTH)
    assert response.status_code == 202
    assert response.json()["results"][0]["status"] == "accepted"

    drenar()
    params = {"device_id": "rover-01", "from_": "2020-01-01T00:00:00Z", "to": "2030-01-01T00:00:00Z"}
    [guardado] = client.get("/events", params=params, headers=HEADERS_AUTH).json()["events"]
    assert guardado["event_id"] == _evento_dict()["event_id"]


def test_post_batch_rechaza_api_key_invalida():
    response = client.post(
        "/events/batch",
        json={"events": [_evento_dict()]},
        headers={"X-Api-Key": "clave-que-no-existe"},
    )
    assert response.status_code == 401


def test_post_batch_es_idempotente(drenar):
    evento = _evento_dict()
    client.post("/events/batch", json={"events": [evento]}, headers=HEADERS_AUTH)
    client.post("/events/batch", json={"events": [evento]}, headers=HEADERS_AUTH)  # mismo event_id, dos veces
    drenar()

    respuesta = client.get(
        "/events",
        params={"device_id": "rover-01", "from_": "2020-01-01T00:00:00Z", "to": "2030-01-01T00:00:00Z"},
        headers=HEADERS_AUTH,
    )
    assert respuesta.json()["count"] == 1  # no se duplicó


def test_get_events_exige_clave():
    params = {"device_id": "rover-01", "from_": "2020-01-01T00:00:00Z", "to": "2030-01-01T00:00:00Z"}
    assert client.get("/events", params=params).status_code == 422  # falta la cabecera
    assert client.get("/events", params=params, headers={"X-Api-Key": "no-existe"}).status_code == 401


@pytest.mark.parametrize("cambio", [{"from_": "basura"}, {"limit": -1}, {"offset": -1}])
def test_get_events_parametros_invalidos_son_error_del_cliente(cambio):
    params = {"device_id": "rover-01", "from_": "2020-01-01T00:00:00Z", "to": "2030-01-01T00:00:00Z", **cambio}
    assert client.get("/events", params=params, headers=HEADERS_AUTH).status_code == 422


def test_get_events_respeta_limit(drenar):
    for i in range(1, 6):
        client.post(
            "/events/batch",
            json={"events": [_evento_dict(event_id=str(uuid4()), sequence_number=i)]},
            headers=HEADERS_AUTH,
        )
    drenar()

    respuesta = client.get(
        "/events",
        params={"device_id": "rover-01", "from_": "2020-01-01T00:00:00Z", "to": "2030-01-01T00:00:00Z", "limit": 2},
        headers=HEADERS_AUTH,
    )
    assert respuesta.json()["count"] == 2


def test_metrics_requiere_api_key():
    # Sin header en absoluto: FastAPI la rechaza como error de validación
    # (422), no como fallo de autenticación (401) — mismo comportamiento
    # que ya tenía /events/batch para un X-Api-Key ausente.
    response = client.get("/metrics")
    assert response.status_code == 422


def test_metrics_rechaza_api_key_invalida():
    response = client.get("/metrics", headers={"X-Api-Key": "clave-que-no-existe"})
    assert response.status_code == 401


def test_metrics_responde_con_api_key_valida():
    response = client.get("/metrics", headers=HEADERS_AUTH)
    assert response.status_code == 200
    data = response.json()
    assert "ingestion_latency_seconds" in data
    assert "device_health" in data
