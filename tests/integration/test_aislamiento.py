"""Identidad, idempotencia por dispositivo y aislamiento con RLS (ADR 007)."""
from uuid import uuid4

import psycopg2
import pytest
from fastapi.testclient import TestClient

import backend.main as main
from backend.admin import SCHEMA, dar_de_alta
from backend.auth import Identidad
from backend.db import session
from backend.db.session import CONSUMIDOR, PoolConexiones, RolInseguro, conectar, get_admin_connection
from tests.integration.conftest import admin

client = TestClient(main.app)
A, B, OPERADOR = ({"X-Api-Key": f"clave-{x}"} for x in ("aislado-a", "aislado-b", "operador-test"))
RANGO = {"from_": "2020-01-01T00:00:00Z", "to": "2030-01-01T00:00:00Z"}


@pytest.fixture(scope="module", autouse=True)
def identidades():
    dar_de_alta("alta-dispositivo", "aislado-a", "clave-aislado-a")
    dar_de_alta("alta-dispositivo", "aislado-b", "clave-aislado-b")
    dar_de_alta("alta-operador", "operador-test", "clave-operador-test")


@pytest.fixture(autouse=True)
def entorno_limpio(base_limpia):
    main.limiter.reset()


def _evento(device_id="aislado-a", **cambios):
    return {
        "event_id": str(uuid4()), "device_id": device_id, "sequence_number": 1,
        "timestamp": 1785090840.0, "signal_type": "gps", "source_type": "simulated",
        "payload": {"lat": 40.4}, "schema_version": 1, **cambios,
    }


def _enviar(eventos, headers=A):
    r = client.post("/events/batch", json={"events": eventos}, headers=headers)
    assert r.status_code == 202, r.text
    return [x["status"] for x in r.json()["results"]]


def _leer(device_id, headers):
    return client.get("/events", params={"device_id": device_id, **RANGO}, headers=headers)


# --- Identidad -------------------------------------------------------------

def test_evento_en_nombre_de_otro_se_rechaza_y_se_registra(drenar):
    ajeno = _evento("aislado-b")
    assert _enviar([_evento(), ajeno, _evento()]) == ["accepted", "rejected", "accepted"]
    drenar()
    assert admin("SELECT DISTINCT device_id FROM events") == [("aislado-a",)]
    # La anomalía se atribuye a quien envió, no a quien dice ser.
    [(quien, detalle)] = admin("SELECT device_id, detail FROM audit_log WHERE result = 'identity_mismatch'")
    assert quien == "aislado-a" and "aislado-b" in detalle and ajeno["event_id"] in detalle


def test_sin_device_id_en_el_evento_se_usa_la_identidad_de_la_clave(drenar):
    evento = _evento()
    del evento["device_id"]
    assert _enviar([evento]) == ["accepted"]
    drenar()
    assert admin("SELECT device_id FROM events") == [("aislado-a",)]


# --- Aislamiento -----------------------------------------------------------

def test_lectura_por_http(drenar):
    _enviar([_evento("aislado-a")], A)
    _enviar([_evento("aislado-b")], B)
    drenar()
    assert _leer("aislado-a", A).json()["count"] == 1
    assert _leer("aislado-b", A).status_code == 403
    assert _leer("aislado-a", OPERADOR).json()["count"] == 1
    assert _leer("aislado-b", OPERADOR).json()["count"] == 1


def test_metricas_solo_del_dispositivo_salvo_para_el_operador(drenar):
    _enviar([_evento("aislado-a")], A)
    _enviar([_evento("aislado-b")], B)
    drenar()

    def dispositivos(headers):
        return {d["device_id"] for d in client.get("/metrics", headers=headers).json()["device_health"]}

    assert dispositivos(A) == {"aislado-a"}
    assert dispositivos(OPERADOR) == {"aislado-a", "aislado-b"}


def test_operador_no_puede_escribir():
    assert client.post("/events/batch", json={"events": [_evento()]}, headers=OPERADOR).status_code == 403


def test_rls_protege_aunque_la_consulta_olvide_el_where(drenar):
    """El motivo de tener RLS: un error en una consulta no filtra datos ajenos."""
    _enviar([_evento("aislado-a")], A)
    _enviar([_evento("aislado-b")], B)
    drenar()
    pool = PoolConexiones(size=1)  # una sola conexión: todas las sesiones la comparten

    def visibles(cursor):
        cursor.execute("SELECT device_id FROM events ORDER BY 1")
        return [d for (d,) in cursor.fetchall()]

    for _ in range(3):
        with pool.sesion(Identidad("dispositivo", "aislado-a")) as conn, conn.cursor() as cursor:
            assert visibles(cursor) == ["aislado-a"]
        with pool.sesion(Identidad("operador", "x")) as conn, conn.cursor() as cursor:
            assert visibles(cursor) == ["aislado-a", "aislado-b"]
        with pool.sesion(Identidad("dispositivo", "aislado-b")) as conn, conn.cursor() as cursor:
            assert visibles(cursor) == ["aislado-b"]
        with pool.conexion() as conn, conn.cursor() as cursor:  # sin identidad
            assert visibles(cursor) == []


@pytest.mark.parametrize("identidad, sql", [
    (Identidad("dispositivo", "aislado-a"),
     "INSERT INTO event_ids (device_id, event_id) VALUES ('aislado-a', gen_random_uuid())"),
    (Identidad("dispositivo", "aislado-a"),
     "INSERT INTO audit_log (device_id, action, result) VALUES ('aislado-a', 'x', 'x')"),
    (Identidad("dispositivo", "aislado-a"), "SELECT * FROM devices"),
    (Identidad("dispositivo", "aislado-a"), "SELECT * FROM operadores"),
    (Identidad("dispositivo", "aislado-a"), "DELETE FROM events"),
    (Identidad("dispositivo", "aislado-a"), "UPDATE audit_log SET result = 'x'"),
    (Identidad("dispositivo", "aislado-a"), "ALTER TABLE events DISABLE ROW LEVEL SECURITY"),
    (Identidad("operador", "x"), "INSERT INTO audit_log (action, result) VALUES ('x', 'x')"),
])
def test_permisos_minimos(identidad, sql):
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        with PoolConexiones(size=1).sesion(identidad) as conn, conn.cursor() as cursor:
            cursor.execute(sql)


@pytest.mark.parametrize("sql", [
    "SELECT * FROM devices", "SELECT * FROM audit_log", "DELETE FROM events",
    "UPDATE events SET payload = '{}'", "DELETE FROM event_ids", "SET ROLE atlas_lector",
])
def test_permisos_minimos_del_consumidor(sql):
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        with PoolConexiones(abrir=lambda: conectar(CONSUMIDOR), size=1).conexion() as conn:
            conn.cursor().execute(sql)


def test_nadie_arranca_con_un_usuario_que_se_salta_rls():
    with pytest.raises(RolInseguro):
        conectar((session.os.getenv("POSTGRES_USER"), "POSTGRES_PASSWORD"))


# --- Migración --------------------------------------------------------------

def test_migrar_una_instalacion_anterior_conserva_los_datos():
    conn = get_admin_connection()
    conn.autocommit = True
    conn.cursor().execute("DROP DATABASE IF EXISTS migracion_test")
    conn.cursor().execute("CREATE DATABASE migracion_test")
    try:
        vieja = psycopg2.connect(**{**session._SERVIDOR, "dbname": "migracion_test"},
                                 user=session.os.getenv("POSTGRES_USER"),
                                 password=session.os.getenv("POSTGRES_PASSWORD"))
        with vieja, vieja.cursor() as cursor:
            cursor.execute("""
                CREATE EXTENSION IF NOT EXISTS timescaledb;
                CREATE TABLE events (
                    event_id UUID NOT NULL, device_id TEXT NOT NULL, sequence_number INTEGER NOT NULL,
                    timestamp TIMESTAMPTZ NOT NULL, signal_type TEXT NOT NULL, source_type TEXT NOT NULL,
                    payload JSONB NOT NULL, schema_version INTEGER NOT NULL DEFAULT 1,
                    received_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (event_id, timestamp));
                SELECT create_hypertable('events', 'timestamp');
                INSERT INTO events SELECT gen_random_uuid(), 'd' || g % 3, g, now() - g * interval '1 day',
                    'gps', 'simulated', '{"a": 1}' FROM generate_series(1, 30) g;
            """)
        for _ in range(2):  # aplicarlo dos veces no cambia nada
            with vieja, vieja.cursor() as cursor:
                cursor.execute(SCHEMA.read_text())
                cursor.execute("SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM event_ids)")
                assert cursor.fetchone() == (30, 30)
        vieja.close()
    finally:
        conn.cursor().execute("DROP DATABASE IF EXISTS migracion_test WITH (FORCE)")
        conn.close()
