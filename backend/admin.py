"""Tareas de administración. Usan las credenciales POSTGRES_*, no las de la API.

    python -m backend.admin preparar
    python -m backend.admin alta-dispositivo rover-01
    python -m backend.admin alta-operador juan

Las altas imprimen una clave nueva una sola vez: la base de datos guarda su hash.
"""
import argparse
import os
import secrets
from pathlib import Path

from psycopg2 import sql

from backend.auth import hashear_api_key
from backend.broker import crear_topics
from backend.db.session import ANALISTA, API, CONSUMIDOR, get_admin_connection

SCHEMA = Path(__file__).parent / "db" / "schema.sql"
ENV = Path(__file__).parent.parent / ".env"
_TABLAS = {"alta-dispositivo": ("devices", "device_id"), "alta-operador": ("operadores", "nombre")}


def _clave_de_rol(variable: str) -> str:
    """La del entorno o, si falta, una nueva que se guarda en .env."""
    clave = os.getenv(variable)
    if not clave:
        clave = os.environ[variable] = secrets.token_urlsafe(32)
        anterior = ENV.read_text() if ENV.exists() else ""
        lineas = [linea for linea in anterior.splitlines() if linea.strip() != f"{variable}="]
        ENV.write_text("\n".join([*lineas, f"{variable}={clave}"]) + "\n")
        print(f"{variable} generada y guardada en .env")
    return clave


def preparar() -> None:
    claves = {rol: _clave_de_rol(variable) for rol, variable in (API, CONSUMIDOR, ANALISTA)}
    conn = get_admin_connection()
    with conn, conn.cursor() as cursor:
        # La migración de una tabla grande puede superar el límite de 5 s por consulta.
        cursor.execute("SET LOCAL statement_timeout = 0")
        cursor.execute(SCHEMA.read_text())
        for rol, clave in claves.items():
            cursor.execute(sql.SQL("ALTER ROLE {} PASSWORD {}").format(sql.Identifier(rol), sql.Literal(clave)))
    conn.close()
    crear_topics()


def dar_de_alta(comando: str, nombre: str, clave: str | None = None) -> str:
    """Registra o rota la clave de `nombre`. Devuelve la clave en claro."""
    tabla, columna = _TABLAS[comando]
    clave = clave or secrets.token_urlsafe(32)
    conn = get_admin_connection()
    with conn, conn.cursor() as cursor:
        cursor.execute(
            sql.SQL("""
                INSERT INTO {tabla} ({columna}, api_key_hash) VALUES (%s, %s)
                ON CONFLICT ({columna}) DO UPDATE SET api_key_hash = EXCLUDED.api_key_hash
            """).format(tabla=sql.Identifier(tabla), columna=sql.Identifier(columna)),
            (nombre, hashear_api_key(clave)),
        )
    conn.close()
    return clave


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    comandos = parser.add_subparsers(dest="comando", required=True)
    comandos.add_parser("preparar")
    for comando in _TABLAS:
        comandos.add_parser(comando).add_argument("nombre")
    args = parser.parse_args()

    if args.comando == "preparar":
        preparar()
        print("Base de datos y topics preparados")
    else:
        print(dar_de_alta(args.comando, args.nombre))


if __name__ == "__main__":
    main()
