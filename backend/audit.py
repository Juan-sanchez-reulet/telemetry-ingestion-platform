from psycopg2.extras import execute_values


def registrar_auditoria(conn, filas: list[tuple]) -> None:
    """Inserta filas (device_id, action, result, detail) en la transacción de `conn`.

    No hace commit: la auditoría se confirma o se descarta junto con los datos
    que describe, para que un reintento nunca deje filas de auditoría huérfanas.
    """
    if not filas:
        return
    with conn.cursor() as cursor:
        execute_values(
            cursor,
            "INSERT INTO audit_log (device_id, action, result, detail) VALUES %s",
            filas,
            page_size=len(filas),
        )
