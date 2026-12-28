"""Pool acotado de conexiones (ADR 006)."""
import time

import psycopg2
import pytest

from backend.db.session import PoolAgotado, PoolConexiones
from tests.integration.conftest import admin


def test_pool_agotado_falla_dentro_del_tiempo_maximo():
    pool = PoolConexiones(size=1, timeout=0.2)
    with pool.conexion():
        inicio = time.monotonic()
        with pytest.raises(PoolAgotado):
            with pool.conexion():
                pass
        assert 0.15 < time.monotonic() - inicio < 1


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
    admin("SELECT pg_terminate_backend(pid) FROM unnest(%s) pid", pids)

    with pytest.raises(psycopg2.OperationalError):
        with pool.conexion() as conn, conn.cursor() as cursor:
            cursor.execute("SELECT 1")

    # Un solo fallo basta para descartar también las otras dos.
    with pool.conexion() as a, pool.conexion() as b, pool.conexion() as c:
        for conn in (a, b, c):
            with conn.cursor() as cursor:
                cursor.execute("SELECT 1")
