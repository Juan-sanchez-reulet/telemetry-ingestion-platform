"""Garantías de la sesión de base de datos: pool acotado y un commit por batch."""
import threading
import time
from uuid import uuid4

import psycopg2
import pytest
from fastapi.testclient import TestClient

import backend.main as main
from backend.db.session import PoolAgotado, PoolConexiones, get_admin_connection

client = TestClient(main.app)
HEADERS = {"X-Api-Key": "clave-secreta-123"}


def _consulta(sql, *args):
    conn = get_admin_connection()
    with conn.cursor() as cursor:
        cursor.execute(sql, args)
        filas = cursor.fetchall() if cursor.description else None
    conn.commit()
    conn.close()
    return filas


@pytest.fixture(autouse=True)
def entorno_limpio():
    main.limiter.reset()
    _consulta("TRUNCATE TABLE events, event_ids, audit_log")


def _evento(**cambios):
    return {
        "event_id": str(uuid4()), "device_id": "rover-01", "sequence_number": 1,
        "timestamp": 1785090840.0, "signal_type": "gps", "source_type": "simulated",
        "payload": {"lat": 40.4}, "schema_version": 1, **cambios,
    }


def _enviar(eventos):
    return client.post("/events/batch", json={"events": eventos}, headers=HEADERS)


def _total_eventos():
    return _consulta("SELECT COUNT(*) FROM events")[0][0]


# --- Lotes -----------------------------------------------------------------

@pytest.mark.parametrize("cambio", [
    {"sequence_number": -5}, {"signal_type": "inventado"}, {"payload": {}},
    {"timestamp": "ayer"}, {"sequence_number": 2**31}, {"event_id": None},
])
def test_un_evento_invalido_no_afecta_a_los_otros_49(cambio):
    eventos = [_evento() for _ in range(50)]
    eventos[22] = _evento(**cambio)

    respuesta = _enviar(eventos)

    assert respuesta.status_code == 200
    estados = [r["status"] for r in respuesta.json()["results"]]
    assert estados == ["synced"] * 22 + ["rejected"] + ["synced"] * 27  # mismo orden que el batch
    assert _total_eventos() == 49
    assert _consulta("SELECT COUNT(*) FROM audit_log WHERE result = 'rejected'")[0][0] == 1


def test_error_dentro_de_postgres_tampoco_afecta_a_los_demas():
    # Un NUL pasa la validación de Pydantic, pero JSONB no lo admite: el fallo
    # ocurre con la transacción abierta y obliga a usar los savepoints.
    eventos = [_evento() for _ in range(50)]
    eventos[22] = _evento(payload={"nota": "a\x00b"})

    estados = {r["event_id"]: r["status"] for r in _enviar(eventos).json()["results"]}

    assert estados[eventos[22]["event_id"]] == "rejected"
    assert list(estados.values()).count("synced") == 49
    assert _total_eventos() == 49


def test_duplicado_dentro_del_mismo_batch():
    evento = _evento()
    estados = [r["status"] for r in _enviar([evento, evento]).json()["results"]]
    assert sorted(estados) == ["duplicate", "synced"]
    assert _total_eventos() == 1


def test_respuesta_perdida_tras_el_commit_no_duplica_al_reenviar():
    """El servidor confirma y muere antes de responder: el edge reenvía todo."""
    eventos = [_evento() for _ in range(50)]
    _enviar(eventos)  # el edge nunca llega a ver esta respuesta

    estados = [r["status"] for r in _enviar(eventos).json()["results"]]

    assert estados == ["duplicate"] * 50
    assert _total_eventos() == 50


def test_fallo_antes_del_commit_no_deja_ni_eventos_ni_auditoria(monkeypatch):
    original = main.guardar_batch

    def guardar_y_caer(*args):
        original(*args)
        raise psycopg2.OperationalError("conexión perdida justo antes del commit")

    monkeypatch.setattr(main, "guardar_batch", guardar_y_caer)

    respuesta = _enviar([_evento() for _ in range(50)])

    assert respuesta.status_code == 503  # transitorio: el edge debe reintentar
    assert _total_eventos() == 0
    assert _consulta("SELECT COUNT(*) FROM audit_log")[0][0] == 0


def test_batches_solapados_en_orden_inverso_no_se_interbloquean():
    eventos = [_evento() for _ in range(300)]
    codigos = []

    def enviar(lote):
        codigos.append(_enviar(lote).status_code)

    for _ in range(5):
        _consulta("TRUNCATE TABLE events, event_ids")
        hilos = [threading.Thread(target=enviar, args=(lote,)) for lote in (eventos, eventos[::-1])]
        [h.start() for h in hilos]
        [h.join() for h in hilos]
        assert _total_eventos() == 300

    assert codigos == [200] * 10


# --- Pool ------------------------------------------------------------------

def test_pool_agotado_falla_dentro_del_tiempo_maximo():
    pool = PoolConexiones(size=1, timeout=0.2)
    with pool.conexion():
        inicio = time.monotonic()
        with pytest.raises(PoolAgotado):
            with pool.conexion():
                pass
        assert 0.15 < time.monotonic() - inicio < 1


def test_pool_agotado_se_traduce_en_503(monkeypatch):
    pool = PoolConexiones(size=1, timeout=0.05)
    monkeypatch.setattr(main, "pool", pool)
    with pool.conexion():
        respuesta = _enviar([_evento()])
    assert respuesta.status_code == 503
    assert respuesta.headers["Retry-After"] == "1"
    assert _enviar([_evento()]).status_code == 200  # al liberarse, vuelve a funcionar


def test_pool_reutiliza_la_conexion_y_la_devuelve_limpia():
    pool = PoolConexiones(size=1)
    with pool.conexion() as primera, primera.cursor() as cursor:
        cursor.execute("SET LOCAL app.device_id = 'A'")
    with pytest.raises(psycopg2.DataError):
        with pool.conexion() as conn, conn.cursor() as cursor:
            cursor.execute("SET LOCAL app.device_id = 'A'")
            cursor.execute("SELECT 'x'::integer")
    with pool.conexion() as segunda, segunda.cursor() as cursor:
        assert segunda is primera
        cursor.execute("SELECT current_setting('app.device_id', true)")
        assert not cursor.fetchone()[0]  # la identidad de A no sobrevive


def test_pool_se_recupera_si_postgres_cierra_las_conexiones():
    pool = PoolConexiones(size=3)
    with pool.conexion() as a, pool.conexion() as b, pool.conexion() as c:
        pids = [x.info.backend_pid for x in (a, b, c)]
    _consulta("SELECT pg_terminate_backend(pid) FROM unnest(%s) pid", pids)

    with pytest.raises(psycopg2.OperationalError):
        with pool.conexion() as conn, conn.cursor() as cursor:
            cursor.execute("SELECT 1")

    # Un solo fallo basta para descartar también las otras dos.
    with pool.conexion() as a, pool.conexion() as b, pool.conexion() as c:
        for conn in (a, b, c):
            with conn.cursor() as cursor:
                cursor.execute("SELECT 1")
