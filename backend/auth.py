import hashlib
import threading
import time
from dataclasses import dataclass

import psycopg2

from backend.db.session import PoolAgotado, PoolConexiones


@dataclass(frozen=True)
class Identidad:
    rol: str  # "dispositivo" u "operador"
    id: str

    @property
    def es_operador(self) -> bool:
        return self.rol == "operador"


def hashear_api_key(api_key: str) -> str:
    return hashlib.sha256(api_key.encode()).hexdigest()


def validar_api_key(conn, api_key: str) -> Identidad | None:
    with conn.cursor() as cursor:
        cursor.execute("SELECT rol, id FROM autenticar(%s)", (hashear_api_key(api_key),))
        fila = cursor.fetchone()
    return Identidad(*fila) if fila else None


class Autenticador:
    """Valida claves recordando las válidas durante un tiempo.

    Sin esto, la ingesta dependería de Postgres en cada petición y Redpanda no
    serviría para seguir aceptando eventos durante una caída. A cambio, una
    clave revocada sigue funcionando hasta VIGENCIA, o hasta GRACIA si Postgres
    no responde. Las claves inválidas no se recuerdan: un alta es inmediata.
    """

    VIGENCIA = 30.0
    GRACIA = 600.0
    MAXIMO = 10_000

    def __init__(self, pool: PoolConexiones):
        self._pool = pool
        self._lock = threading.Lock()
        self._conocidas: dict[str, tuple[Identidad, float]] = {}

    def __call__(self, api_key: str) -> Identidad | None:
        clave, ahora = hashear_api_key(api_key), time.monotonic()
        conocida, desde = self._conocidas.get(clave, (None, 0.0))
        if conocida and ahora - desde < self.VIGENCIA:
            return conocida
        try:
            with self._pool.conexion() as conn:
                identidad = validar_api_key(conn, api_key)
        except (PoolAgotado, psycopg2.OperationalError, psycopg2.InterfaceError):
            if conocida and ahora - desde < self.GRACIA:
                return conocida
            raise
        with self._lock:
            self._conocidas.pop(clave, None)
            if identidad:
                while len(self._conocidas) >= self.MAXIMO:
                    self._conocidas.pop(next(iter(self._conocidas)))  # la más antigua
                self._conocidas[clave] = (identidad, ahora)
        return identidad
