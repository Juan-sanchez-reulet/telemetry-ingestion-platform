from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from backend.admin import dar_de_alta
from backend.main import app
from gemelo import comparar as cli
from gemelo.alinear import comparar
from gemelo.reproducir import gemelo, ventanas
from shared.telemetry_event import SourceType
from tests.viaje import COCHE, INICIO, conducir

cliente = TestClient(app)


def _enviar(eventos, clave):
    r = cliente.post("/events/batch", headers={"X-Api-Key": clave},
                     json={"events": [e.model_dump(mode="json") for e in eventos]})
    assert r.status_code == 202
    return {x["status"] for x in r.json()["results"]}


def test_del_coche_a_la_comparacion_pasando_por_postgres(base_limpia, drenar, monkeypatch):
    claves = {d: dar_de_alta("alta-dispositivo", d) for d in ("coche-test", "coche-test-sim")}
    operador = dar_de_alta("alta-operador", "comparador")
    senales = conducir(60)
    reales = list(ventanas(senales, "viaje", "coche-test", SourceType.REPLAY, INICIO, desfase=0.05))
    simulados = list(ventanas(gemelo(senales, COCHE), "viaje", "coche-test-sim", SourceType.SIMULATED, INICIO))
    assert _enviar(reales, claves["coche-test"]) == {"accepted"}
    _enviar(reales, claves["coche-test"])  # reintento de la misma reproducción
    _enviar(simulados, claves["coche-test-sim"])
    drenar()

    monkeypatch.setattr(cli.requests, "get", lambda url, headers, params, timeout: _lanzable(
        cliente.get("/events", headers=headers, params=params)))
    monkeypatch.setattr(cli, "PAGINA", 25)  # obliga a pedir varias páginas
    inicio = datetime.fromtimestamp(INICIO, timezone.utc)
    lados = [cli.leer_reproduccion("", operador, d, inicio, 1)["viaje"] for d in claves]
    assert [len(x) for x in lados] == [60, 60]

    r = comparar(*lados, INICIO)
    assert r["cobertura"] > 0.99
    assert r["reloj"]["desfase_s"] == pytest.approx(0.05, abs=0.003)
    assert r["diferencias"]["yaw_rate_dps"]["rmse"] < 0.2


def _lanzable(respuesta):
    assert respuesta.status_code == 200
    return respuesta


def test_la_api_rechaza_una_ventana_mal_formada(base_limpia):
    clave = dar_de_alta("alta-dispositivo", "coche-test")
    evento = next(ventanas(conducir(1), "viaje", "coche-test", SourceType.REPLAY, INICIO)).model_dump(mode="json")
    evento["payload"]["signals"]["steering_deg"].pop()
    r = cliente.post("/events/batch", headers={"X-Api-Key": clave}, json={"events": [evento]})
    assert r.json()["results"][0]["status"] == "rejected"
    assert "payload" in r.json()["results"][0]["error"]
