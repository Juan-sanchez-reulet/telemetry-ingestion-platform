"""Persistencia de un batch: una sola transacción, con resultado por evento."""
from collections import Counter

import psycopg2
from psycopg2.extras import Json, execute_values
from pydantic import ValidationError

from backend.audit import registrar_auditoria
from shared.telemetry_event import TelemetryEvent

ACCION = "POST /events/batch"

_INSERT = """
    INSERT INTO events (event_id, device_id, sequence_number, timestamp, signal_type,
                        source_type, payload, schema_version, retry_count_al_llegar)
    VALUES %s
    ON CONFLICT (event_id, timestamp) DO NOTHING
    RETURNING event_id::text
"""
_PLANTILLA = "(%s, %s, %s, to_timestamp(%s), %s, %s, %s, %s, %s)"

# Errores causados por los datos de un evento. Los demás (conexión, timeout,
# deadlock) no son culpa del evento: se propagan para que el batch se reintente.
_ERRORES_DE_DATOS = (psycopg2.DataError, psycopg2.IntegrityError, ValueError)


def validar_eventos(crudos: list[dict]) -> tuple[dict[int, tuple], dict[int, dict]]:
    """Separa filas listas para insertar de resultados `rejected`.

    Ambos van indexados por la posición del evento en el batch, para poder
    responder en el mismo orden en que se recibió.

    Se ejecuta sin conexión prestada: validar es CPU y no debe ocupar el pool.
    """
    filas, rechazados = {}, {}
    for i, crudo in enumerate(crudos):
        try:
            evento = TelemetryEvent.model_validate(crudo)
            reintentos = int(crudo.get("retry_count_al_llegar", 0))
        except ValidationError as e:
            campos = sorted({str(error["loc"][0]) for error in e.errors() if error["loc"]})
            rechazados[i] = _rechazo(crudo.get("event_id"), f"campos inválidos: {', '.join(campos)}")
            continue
        except (TypeError, ValueError):
            rechazados[i] = _rechazo(crudo.get("event_id"), "campos inválidos: retry_count_al_llegar")
            continue
        filas[i] = (
            str(evento.event_id), evento.device_id, evento.sequence_number, evento.timestamp,
            evento.signal_type.value, evento.source_type.value, Json(evento.payload),
            evento.schema_version, reintentos,
        )
    return filas, rechazados


def guardar_batch(conn, device_id: str, filas: dict[int, tuple], rechazados: dict[int, dict]) -> list[dict]:
    """Inserta las filas y su auditoría en la transacción de `conn`."""
    # Orden estable: dos batches solapados (un reintento mientras el original
    # sigue en curso) bloquean las claves en el mismo orden y no se interbloquean.
    filas = dict(sorted(filas.items(), key=lambda par: (par[1][0], par[1][3])))
    resultados = dict(rechazados)

    with conn.cursor() as cursor:
        cursor.execute("SAVEPOINT lote")
        try:
            insertados = Counter(_insertar(cursor, list(filas.values())))
        except _ERRORES_DE_DATOS:
            # Un evento pasó la validación pero Postgres no lo admite (p. ej. un
            # carácter NUL). Solo entonces se paga el coste de ir uno por uno.
            cursor.execute("ROLLBACK TO SAVEPOINT lote")
            insertados, no_admitidos = _insertar_uno_a_uno(cursor, filas)
            resultados |= no_admitidos

    for i, fila in filas.items():
        if i in resultados:
            continue
        event_id = fila[0]
        nuevo = insertados[event_id] > 0
        insertados[event_id] -= nuevo
        resultados[i] = {"event_id": event_id, "status": "synced" if nuevo else "duplicate"}

    ordenados = [resultados[i] for i in sorted(resultados)]
    registrar_auditoria(conn, [
        *((device_id, ACCION, "duplicate", r["event_id"]) for r in ordenados if r["status"] == "duplicate"),
        *((device_id, ACCION, "rejected", _texto_seguro(f"{r['event_id']}: {r['error']}"))
          for r in ordenados if r["status"] == "rejected"),
        (device_id, ACCION, "accepted", f"{len(ordenados)} eventos procesados"),
    ])
    return ordenados


def _insertar(cursor, filas: list[tuple]) -> list[str]:
    if not filas:
        return []
    devueltas = execute_values(cursor, _INSERT, filas, template=_PLANTILLA, page_size=len(filas), fetch=True)
    return [event_id for (event_id,) in devueltas]


def _insertar_uno_a_uno(cursor, filas: dict[int, tuple]) -> tuple[Counter, dict[int, dict]]:
    insertados, rechazados = Counter(), {}
    for i, fila in filas.items():
        cursor.execute("SAVEPOINT evento")
        try:
            insertados.update(_insertar(cursor, [fila]))
        except _ERRORES_DE_DATOS:
            cursor.execute("ROLLBACK TO SAVEPOINT evento")
            rechazados[i] = _rechazo(fila[0], "la base de datos no admite su contenido")
        else:
            cursor.execute("RELEASE SAVEPOINT evento")
    return insertados, rechazados


def _rechazo(event_id, motivo: str) -> dict:
    return {
        "event_id": event_id if event_id is not None else "desconocido",
        "status": "rejected",
        "error": f"evento inválido: {motivo}",
    }


def _texto_seguro(texto: str) -> str:
    """El event_id de un evento rechazado es texto arbitrario del cliente."""
    return texto.replace("\x00", "")[:300]
