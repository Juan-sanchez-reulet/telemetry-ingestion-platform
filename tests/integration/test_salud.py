import logging

import psycopg2
import pytest
from fastapi.testclient import TestClient

from backend.admin import dar_de_alta
from backend.db.session import ANALISTA, API, CONSUMIDOR, conectar
from backend.main import app
from backend.salud import Latido, ProcesoPropio
from tests.integration.conftest import admin

cliente = TestClient(app)


@pytest.fixture(autouse=True)
def sin_procesos():
    admin("TRUNCATE procesos")


@pytest.fixture(scope="module")
def operador():
    return {"X-Api-Key": dar_de_alta("alta-operador", "salud-test")}


def componentes(cabecera):
    return cliente.get("/metrics", headers=cabecera).json()["components"]


class Fuente:
    contador = None

    def __init__(self, *lecturas):
        self._lecturas = iter(lecturas)

    def leer(self):
        return next(self._lecturas)


def test_el_operador_ve_cpu_memoria_y_errores(operador):
    fuente = ProcesoPropio()
    latido = Latido("consumidor", CONSUMIDOR, fuente)
    latido.latir()
    logging.getLogger("backend.x").warning("Lote de %d pendiente", 7)
    sum(i * i for i in range(300_000))
    latido.latir()
    [p] = componentes(operador)
    assert p["component"] == "consumidor" and p["alive"]
    assert p["cpu_pct"] > 0 and p["memory_mb"] > 10
    assert (p["errors"], p["last_error"]) == (1, "Lote de 7 pendiente")


def test_un_dispositivo_no_ve_los_componentes(operador):
    Latido("api", API, Fuente((1, 1))).latir()
    clave = dar_de_alta("alta-dispositivo", "salud-coche")
    assert "components" not in cliente.get("/metrics", headers={"X-Api-Key": clave}).json()


def test_un_componente_caido_no_desaparece(operador):
    Latido("api", API, Fuente((1, 1)), "vieja").latir()
    admin("UPDATE procesos SET visto_at = now() - INTERVAL '3 hours'")
    assert [(p["instance"], p["alive"]) for p in componentes(operador)] == [("vieja", False)]
    # Con otra instancia en marcha, la antigua ya no aporta nada.
    Latido("api", API, Fuente((1, 1)), "nueva").latir()
    assert [(p["instance"], p["alive"]) for p in componentes(operador)] == [("nueva", True)]


def test_una_parada_ordenada_no_parece_una_caida(operador):
    latido = Latido("analizador", ANALISTA, Fuente((1, 1)))
    latido.latir()
    latido.detener()
    assert componentes(operador) == []


def test_un_contenedor_reiniciado_no_da_cpu_negativa(operador):
    latido = Latido("postgres", ANALISTA, Fuente((50, 1), (2, 1)))
    latido.latir()
    latido.latir()
    assert componentes(operador)[0]["cpu_pct"] is None


def test_un_rol_no_puede_escribir_el_latido_de_otro():
    Latido("consumidor", CONSUMIDOR, Fuente((1, 1)), "c1").latir()
    conn = conectar(API)
    with conn, conn.cursor() as cursor:
        cursor.execute("UPDATE procesos SET errores = 99 WHERE instancia = 'c1'")
        assert cursor.rowcount == 0
    with pytest.raises(psycopg2.errors.InsufficientPrivilege), conn, conn.cursor() as cursor:
        cursor.execute("INSERT INTO procesos (componente, instancia, rol, memoria_mb) VALUES ('x', 'x', 'atlas_consumidor', 1)")
    conn.close()


def test_los_rechazos_se_cuentan(operador, base_limpia, drenar):
    cliente.get("/events", params={"device_id": "x", "from_": "2026-01-01", "to": "2026-01-02"}, headers={"X-Api-Key": "falsa"})
    drenar()
    assert cliente.get("/metrics", headers=operador).json()["rejections_last_hour"] == {"rejected_auth": 1}
