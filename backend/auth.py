import hashlib
from dataclasses import dataclass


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
