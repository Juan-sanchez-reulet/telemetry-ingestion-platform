import hashlib

from backend.db.session import get_connection


def hashear_api_key(api_key: str) -> str:
    return hashlib.sha256(api_key.encode()).hexdigest()


def validar_api_key(api_key: str) -> str | None:
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("SELECT device_id FROM devices WHERE api_key_hash = %s", (hashear_api_key(api_key),))
    fila = cursor.fetchone()
    conn.close()

    if fila is None:
        return None
    return fila[0]
