import os
import queue
import threading
from contextlib import contextmanager

from dotenv import load_dotenv
import psycopg2

load_dotenv()

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": os.getenv("POSTGRES_PORT"),
    "dbname": os.getenv("POSTGRES_DB"),
    "user": os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD"),
}

# Presupuesto de conexiones: instancias × DB_POOL_SIZE debe quedar por debajo
# de max_connections (100 por defecto en Postgres), dejando margen para
# migraciones, psql y los workers internos de Timescale.
POOL_SIZE = int(os.getenv("DB_POOL_SIZE", "10"))
POOL_TIMEOUT_SECONDS = int(os.getenv("DB_POOL_TIMEOUT_MS", "500")) / 1000


def get_connection():
    """Conexión suelta, fuera del pool. Para tests y scripts, no para endpoints."""
    return psycopg2.connect(
        **DB_CONFIG, connect_timeout=3, options="-c statement_timeout=5000"
    )


class PoolAgotado(Exception):
    """Ninguna conexión quedó libre dentro del tiempo máximo de espera."""


class PoolConexiones:
    """Número fijo de conexiones reutilizables, con espera limitada.

    Cada hueco contiene una conexión abierta o None (todavía sin abrir). Quien
    no consigue hueco a tiempo recibe PoolAgotado, en vez de esperar sin límite.
    """

    def __init__(self, abrir=get_connection, size=POOL_SIZE, timeout=POOL_TIMEOUT_SECONDS):
        self._abrir = abrir
        self._timeout = timeout
        self._huecos = queue.LifoQueue()
        for _ in range(size):
            self._huecos.put((None, 0))
        self._generacion = 0
        self._lock = threading.Lock()

    @contextmanager
    def conexion(self):
        """Presta una conexión durante una transacción.

        Hace commit al salir y rollback si hay una excepción, así que ninguna
        conexión vuelve al pool con una transacción a medias.
        """
        try:
            conn, generacion = self._huecos.get(timeout=self._timeout)
        except queue.Empty:
            raise PoolAgotado() from None

        try:
            # Si una conexión murió (p. ej. Postgres se reinició), las que se
            # abrieron antes también están muertas: se descartan sin usarlas.
            if conn is not None and generacion != self._generacion:
                conn.close()
                conn = None
            if conn is None:
                generacion = self._generacion
                conn = self._abrir()
            try:
                yield conn
                conn.commit()
            except BaseException:
                if not conn.closed:
                    try:
                        conn.rollback()
                    except psycopg2.Error:
                        conn.close()
                raise
        finally:
            if conn is not None and conn.closed:
                conn = None
                with self._lock:
                    if generacion == self._generacion:
                        self._generacion += 1
            self._huecos.put((conn, generacion))


pool = PoolConexiones()
