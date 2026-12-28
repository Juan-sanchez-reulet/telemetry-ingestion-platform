"""Tareas de administración. Usan las credenciales POSTGRES_*, no las de la API.

    python -m backend.admin preparar
    python -m backend.admin alta-dispositivo rover-01
    python -m backend.admin alta-operador juan

Las altas imprimen una clave nueva una sola vez: la base de datos guarda su hash.
"""
import argparse
import os
import secrets
import sys
from pathlib import Path

from psycopg2 import sql

from backend.auth import hashear_api_key
from backend.db.session import get_admin_connection

SCHEMA = Path(__file__).parent / "db" / "schema.sql"
_TABLAS = {"alta-dispositivo": ("devices", "device_id"), "alta-operador": ("operadores", "nombre")}


def preparar() -> None:
    clave = os.getenv("APP_DB_PASSWORD")
    if not clave:
        sys.exit("Falta APP_DB_PASSWORD en .env (ver .env.example)")
    conn = get_admin_connection()
    with conn, conn.cursor() as cursor:
        # La migración de una tabla grande puede superar el límite de 5 s por consulta.
        cursor.execute("SET LOCAL statement_timeout = 0")
        cursor.execute(SCHEMA.read_text())
        cursor.execute(sql.SQL("ALTER ROLE atlas_api PASSWORD {}").format(sql.Literal(clave)))
    conn.close()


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
        print("Base de datos preparada")
    else:
        print(dar_de_alta(args.comando, args.nombre))


if __name__ == "__main__":
    main()
