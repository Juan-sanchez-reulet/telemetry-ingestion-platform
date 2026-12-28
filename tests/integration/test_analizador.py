import json
from uuid import uuid4

import psycopg2
import pytest
from fastapi.testclient import TestClient

from backend.admin import dar_de_alta
from backend.analizador import Analizador
from backend.db.session import ANALISTA, conectar
from backend.main import app
from gemelo.reproducir import gemelo, ventanas
from shared.telemetry_event import SourceType
from tests.integration.conftest import admin
from tests.viaje import COCHE, INICIO, conducir

cliente = TestClient(app)


@pytest.fixture
def analizador(base_limpia):
    admin("TRUNCATE comparaciones")
    return Analizador(reposo=0)


@pytest.fixture
def claves():
    return {"coche-an": dar_de_alta("alta-dispositivo", "coche-an"),
            "coche-an-sim": dar_de_alta("alta-dispositivo", "coche-an-sim"),
            "operador": dar_de_alta("alta-operador", "analista-test")}


def _enviar(clave, eventos):
    r = cliente.post("/events/batch", headers={"X-Api-Key": clave},
                     json={"events": [e.model_dump(mode="json") for e in eventos]})
    assert {x["status"] for x in r.json()["results"]} == {"accepted"}


def _viaje(claves, nombre="v1", desde=0.0, rueda=1.0, quitar=()):
    senales = conducir(60, volante_minimo=1.5)
    simulada = gemelo(senales, COCHE)
    senales["wheel_rl_kmh"] = senales["wheel_rl_kmh"] * rueda
    reales = list(ventanas(senales, nombre, "coche-an", SourceType.REPLAY, INICIO, desde))
    tarde = [e for i, e in enumerate(reales) if i in quitar]
    _enviar(claves["coche-an"], [e for e in reales if e not in tarde])
    _enviar(claves["coche-an-sim"], ventanas(simulada, nombre, "coche-an-sim", SourceType.SIMULATED, INICIO, desde))
    return tarde


def _viajes(clave):
    r = cliente.get("/comparisons", headers={"X-Api-Key": clave})
    assert r.status_code == 200
    return r.json()["comparisons"]


def test_analiza_una_vez_y_vuelve_si_llegan_datos_tarde(analizador, claves, drenar):
    tarde = _viaje(claves, quitar=range(10, 20))
    drenar()
    assert analizador.ejecutar_una_vez() == 1
    assert analizador.ejecutar_una_vez() == 0
    viaje, = _viajes(claves["operador"])
    assert [a["tipo"] for a in viaje["alerts"]] == ["datos_perdidos"]

    _enviar(claves["coche-an"], tarde)
    drenar()
    assert analizador.ejecutar_una_vez() == 1
    viaje, = _viajes(claves["operador"])
    assert viaje["alerts"] == [] and viaje["result"]["cobertura"] > 0.99


def test_avisa_de_la_rueda_baja_al_tercer_viaje(analizador, claves, drenar):
    for i in range(3):
        _viaje(claves, f"v{i}", desde=60.0 * i, rueda=1.004)
    drenar()
    assert analizador.ejecutar_una_vez() == 3
    avisos = {v["recording"]: v["alerts"] for v in _viajes(claves["operador"])}
    assert avisos["v0"] == avisos["v1"] == []
    assert [(a["tipo"], a["rueda"]) for a in avisos["v2"]] == [("rueda_baja", "rl")]


def test_un_viaje_con_forma_inesperada_no_bloquea_a_los_demas(analizador, claves, drenar):
    _viaje(claves)
    for d in ("coche-an", "coche-an-sim"):
        e = next(ventanas(conducir(1), "raro", d, SourceType.REPLAY, INICIO + 600))
        e.payload["signals"] = {"steering_deg": [1.0]}
        e.payload["replay"] = None if d == "coche-an" else "x"
        _enviar(claves[d], [e])
    drenar()
    assert analizador.ejecutar_una_vez() == 1


def test_si_el_calculo_falla_se_anota_y_no_se_repite_sin_fin(analizador, claves, drenar, monkeypatch):
    _viaje(claves)
    drenar()
    monkeypatch.setattr("backend.analizador.comparar", lambda *a: {}["falta"])
    assert analizador.ejecutar_una_vez() == 1
    assert analizador.ejecutar_una_vez() == 0
    assert _viajes(claves["operador"])[0]["alerts"] == [{"tipo": "no_analizable"}]


def test_cada_dispositivo_ve_solo_sus_comparaciones(analizador, claves, drenar):
    _viaje(claves)
    drenar()
    analizador.ejecutar_una_vez()
    assert len(_viajes(claves["coche-an"])) == 1
    otra = dar_de_alta("alta-dispositivo", f"otro-{uuid4()}")
    assert _viajes(otra) == []

    v = _viajes(claves["operador"])[0]
    assert "traza" not in v["result"]
    parametros = {k: v[k] for k in ("device_id", "replay", "recording")}
    propia = cliente.get("/comparisons/trace", headers={"X-Api-Key": claves["coche-an"]}, params=parametros)
    ajena = cliente.get("/comparisons/trace", headers={"X-Api-Key": otra}, params=parametros)
    assert len(propia.json()["trace"]["t"]) == 600
    assert ajena.status_code == 404


@pytest.mark.parametrize("sql", [
    "INSERT INTO events (event_id) VALUES (gen_random_uuid())", "DELETE FROM comparaciones",
    "SELECT * FROM devices", "SELECT * FROM audit_log", "SET ROLE atlas_lector",
])
def test_permisos_minimos_del_analista(sql):
    conn = conectar(ANALISTA)
    with pytest.raises(psycopg2.errors.InsufficientPrivilege), conn.cursor() as cursor:
        cursor.execute(sql)
    conn.close()


def test_el_panel_no_permite_scripts_ajenos():
    r = cliente.get("/panel")
    politica = r.headers["content-security-policy"]
    assert "default-src 'none'" in politica and "script-src 'sha256-" in politica
    assert "innerHTML" not in r.text
    assert json.dumps("X-Api-Key") in r.text
