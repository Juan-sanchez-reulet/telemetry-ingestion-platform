from backend.db.session import get_connection


def registrar_auditoria(device_id: str | None, action: str, result: str, detail: str = ""):
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO audit_log (device_id, action, result, detail) VALUES (%s, %s, %s, %s)",
        (device_id, action, result, detail),
    )
    conn.commit()
    conn.close()

    