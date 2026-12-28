"""Escritura en Postgres: una transacción por lote de mensajes, idempotente."""
import hashlib
import json
from dataclasses import dataclass

import psycopg2
from psycopg2.extras import Json, execute_values

ACCION = "consumidor"

# Errores causados por los datos de un evento. Los demás (conexión, timeout,
# deadlock) no son culpa del evento: se propagan para reintentar el lote.
ERRORES_DE_DATOS = (psycopg2.DataError, psycopg2.IntegrityError, ValueError, KeyError, TypeError)


@dataclass(frozen=True)
class Registro:
    evento: dict
    recibido: float
    reintentos: int

    @classmethod
    def desde_mensaje(cls, valor: bytes) -> "Registro":
        datos = json.loads(valor)
        return cls(datos["evento"], float(datos["recibido"]), int(datos["reintentos"]))

    @property
    def clave(self) -> tuple[str, str]:
        return self.evento["device_id"], self.evento["event_id"]

    @property
    def hash(self) -> bytes:
        """Hash del evento, sin metadatos de envío: igual en todos los reintentos."""
        return hashlib.sha256(json.dumps(self.evento, sort_keys=True).encode()).digest()


def guardar_lote(conn, registros: list[Registro]) -> tuple[int, list[tuple[Registro, str]]]:
    """Guarda en la transacción de `conn`. Devuelve (nuevos, [(no admitido, motivo)])."""
    with conn.cursor() as cursor:
        cursor.execute("SAVEPOINT lote")
        try:
            return _persistir(cursor, registros)
        except ERRORES_DE_DATOS:
            # Un evento pasó la validación pero Postgres no lo admite. Solo
            # entonces se paga el coste de ir uno por uno.
            cursor.execute("ROLLBACK TO SAVEPOINT lote")

        nuevos, no_admitidos = 0, []
        for registro in registros:
            cursor.execute("SAVEPOINT evento")
            try:
                n, rechazados = _persistir(cursor, [registro])
            except ERRORES_DE_DATOS:
                cursor.execute("ROLLBACK TO SAVEPOINT evento")
                no_admitidos.append((registro, "la base de datos no admite su contenido"))
            else:
                cursor.execute("RELEASE SAVEPOINT evento")
                nuevos += n
                no_admitidos += rechazados
        return nuevos, no_admitidos


def _persistir(cursor, registros: list[Registro]) -> tuple[int, list[tuple[Registro, str]]]:
    if not registros:
        return 0, []

    # Si un identificador se repite dentro del lote, cuenta el primero. El orden
    # de inserción es estable para que dos consumidores que coincidan durante un
    # rebalanceo bloqueen las claves en el mismo orden y no se interbloqueen.
    primeros: dict[tuple, Registro] = {}
    for registro in registros:
        primeros.setdefault(registro.clave, registro)
    primeros = dict(sorted(primeros.items()))
    hashes = {clave: registro.hash for clave, registro in primeros.items()}

    # Reservar el identificador decide quién es el original. Si otra transacción
    # está insertando el mismo, Postgres espera a que termine antes de responder.
    reservados = set(execute_values(
        cursor,
        "INSERT INTO event_ids (device_id, event_id, content_hash) VALUES %s "
        "ON CONFLICT DO NOTHING RETURNING device_id, event_id::text",
        [(*clave, hashes[clave]) for clave in primeros],
        page_size=len(primeros), fetch=True,
    ))
    vistos = [clave for clave in primeros if clave not in reservados]
    if vistos:
        for device_id, event_id, guardado in execute_values(
            cursor,
            "SELECT i.device_id, i.event_id::text, i.content_hash FROM event_ids i "
            "JOIN (VALUES %s) v (d, e) ON i.device_id = v.d AND i.event_id = v.e::uuid",
            vistos, page_size=len(vistos), fetch=True,
        ):
            # NULL: guardado antes de que existieran los hashes. No se puede comparar.
            if guardado is not None:
                hashes[device_id, event_id] = bytes(guardado)

    insertados = set()
    if reservados:
        insertados = set(execute_values(
            cursor,
            """
            INSERT INTO events (event_id, device_id, sequence_number, timestamp, signal_type,
                                source_type, payload, schema_version, retry_count_al_llegar, received_at)
            VALUES %s
            ON CONFLICT DO NOTHING
            RETURNING device_id, event_id::text
            """,
            [_columnas(registro) for clave, registro in primeros.items() if clave in reservados],
            template="(%s, %s, %s, to_timestamp(%s), %s, %s, %s, %s, %s, to_timestamp(%s))",
            page_size=len(reservados), fetch=True,
        ))

    duplicados, no_admitidos = [], []
    for registro in registros:
        clave = registro.clave
        if clave in insertados and primeros[clave] is registro:
            continue
        if registro.hash == hashes[clave]:
            duplicados.append((clave[0], ACCION, "duplicate", clave[1]))
        else:
            no_admitidos.append((registro, "event_id ya usado con otro contenido"))
    registrar_auditoria(cursor, duplicados)
    return len(insertados), no_admitidos


def _columnas(registro: Registro) -> tuple:
    e = registro.evento
    return (
        e["event_id"], e["device_id"], e["sequence_number"], e["timestamp"], e["signal_type"],
        e["source_type"], Json(e["payload"]), e["schema_version"], registro.reintentos, registro.recibido,
    )


def registrar_auditoria(cursor, filas: list[tuple]) -> None:
    """Inserta (device_id, action, result, detail) en la misma transacción que los datos."""
    if filas:
        execute_values(
            cursor, "INSERT INTO audit_log (device_id, action, result, detail) VALUES %s",
            filas, page_size=len(filas),
        )
