"""Persistencia de un batch: una sola transacción, con resultado por evento."""
import hashlib
import json
from dataclasses import dataclass

import psycopg2
from psycopg2.extras import Json, execute_values
from pydantic import ValidationError

from backend.audit import registrar_auditoria
from shared.telemetry_event import TelemetryEvent

ACCION = "POST /events/batch"

# Errores causados por los datos de un evento. Los demás (conexión, timeout,
# deadlock) no son culpa del evento: se propagan para que el batch se reintente.
_ERRORES_DE_DATOS = (psycopg2.DataError, psycopg2.IntegrityError, ValueError)


@dataclass(frozen=True)
class Fila:
    evento: TelemetryEvent
    event_id: str
    hash: bytes
    reintentos: int


def validar_eventos(crudos: list[dict], device_id: str) -> tuple[dict[int, Fila], dict[int, dict]]:
    """Separa filas listas para insertar de resultados `rejected`.

    Ambos van indexados por la posición del evento en el batch, para poder
    responder en el mismo orden en que se recibió.

    La identidad sale de la clave (`device_id`). El campo del evento es opcional
    y solo se contrasta: si no coincide, algo está mal configurado o alguien
    intenta escribir en nombre de otro.

    Se ejecuta sin conexión prestada: validar es CPU y no debe ocupar el pool.
    """
    filas, rechazados = {}, {}
    for i, crudo in enumerate(crudos):
        event_id = crudo.get("event_id")
        declarado = crudo.get("device_id", device_id)
        if declarado != device_id:
            rechazados[i] = _rechazo(event_id, "device_id no corresponde a la clave usada")
            rechazados[i]["_audit"] = ("identity_mismatch", f"{event_id}: declara {declarado}")
            continue
        try:
            evento = TelemetryEvent.model_validate({**crudo, "device_id": device_id})
            reintentos = int(crudo.get("retry_count_al_llegar", 0))
        except ValidationError as e:
            campos = sorted({str(error["loc"][0]) for error in e.errors() if error["loc"]})
            rechazados[i] = _rechazo(event_id, f"campos inválidos: {', '.join(campos)}")
            continue
        except (TypeError, ValueError):
            rechazados[i] = _rechazo(event_id, "campos inválidos: retry_count_al_llegar")
            continue
        filas[i] = Fila(evento, str(evento.event_id), _hash_contenido(evento), reintentos)
    return filas, rechazados


def guardar_batch(conn, device_id: str, filas: dict[int, Fila], rechazados: dict[int, dict]) -> list[dict]:
    """Inserta las filas y su auditoría en la transacción de `conn`."""
    # Orden estable: dos batches solapados (un reintento mientras el original
    # sigue en curso) bloquean las claves en el mismo orden y no se interbloquean.
    filas = dict(sorted(filas.items(), key=lambda par: par[1].event_id))

    with conn.cursor() as cursor:
        cursor.execute("SAVEPOINT lote")
        try:
            guardados = _persistir(cursor, device_id, filas)
        except _ERRORES_DE_DATOS:
            # Un evento pasó la validación pero Postgres no lo admite (p. ej. un
            # carácter NUL). Solo entonces se paga el coste de ir uno por uno.
            cursor.execute("ROLLBACK TO SAVEPOINT lote")
            guardados = _persistir_uno_a_uno(cursor, device_id, filas)

    resultados = [r for _, r in sorted({**rechazados, **guardados}.items())]
    auditoria = []
    for r in resultados:
        especial = r.pop("_audit", None)
        if especial:
            auditoria.append((device_id, ACCION, especial[0], _texto_seguro(especial[1])))
        elif r["status"] == "duplicate":
            auditoria.append((device_id, ACCION, "duplicate", r["event_id"]))
        elif r["status"] == "rejected":
            auditoria.append((device_id, ACCION, "rejected", _texto_seguro(f"{r['event_id']}: {r['error']}")))
    auditoria.append((device_id, ACCION, "accepted", f"{len(resultados)} eventos procesados"))
    registrar_auditoria(conn, auditoria)
    return resultados


def _persistir(cursor, device_id: str, filas: dict[int, Fila]) -> dict[int, dict]:
    if not filas:
        return {}

    # Si un identificador se repite dentro del batch, cuenta el primero.
    primeros: dict[str, int] = {}
    for i, fila in filas.items():
        primeros.setdefault(fila.event_id, i)

    # Reservar el identificador decide quién es el original. Si otra transacción
    # está insertando el mismo, Postgres espera a que termine antes de responder.
    reservados = {event_id for (event_id,) in execute_values(
        cursor,
        "INSERT INTO event_ids (device_id, event_id, content_hash) VALUES %s "
        "ON CONFLICT DO NOTHING RETURNING event_id::text",
        [(device_id, event_id, filas[i].hash) for event_id, i in primeros.items()],
        page_size=len(primeros), fetch=True,
    )}
    hashes = {event_id: filas[primeros[event_id]].hash for event_id in reservados}
    vistos = [event_id for event_id in primeros if event_id not in reservados]
    if vistos:
        cursor.execute(
            "SELECT event_id::text, content_hash FROM event_ids "
            "WHERE device_id = %s AND event_id = ANY(%s::uuid[])", (device_id, vistos))
        hashes |= {event_id: bytes(h) if h is not None else None for event_id, h in cursor.fetchall()}

    insertados = set()
    if reservados:
        insertados = {event_id for (event_id,) in execute_values(
            cursor,
            """
            INSERT INTO events (event_id, device_id, sequence_number, timestamp, signal_type,
                                source_type, payload, schema_version, retry_count_al_llegar)
            VALUES %s
            ON CONFLICT DO NOTHING
            RETURNING event_id::text
            """,
            [_columnas(filas[i]) for event_id, i in primeros.items() if event_id in reservados],
            template="(%s, %s, %s, to_timestamp(%s), %s, %s, %s, %s, %s)",
            page_size=len(reservados), fetch=True,
        )}

    resultados = {}
    for i, fila in filas.items():
        if fila.event_id in insertados and primeros[fila.event_id] == i:
            resultados[i] = {"event_id": fila.event_id, "status": "synced"}
        elif hashes[fila.event_id] in (None, fila.hash):
            resultados[i] = {"event_id": fila.event_id, "status": "duplicate"}
        else:
            resultados[i] = _rechazo(fila.event_id, "event_id ya usado con otro contenido")
    return resultados


def _persistir_uno_a_uno(cursor, device_id: str, filas: dict[int, Fila]) -> dict[int, dict]:
    resultados = {}
    for i, fila in filas.items():
        cursor.execute("SAVEPOINT evento")
        try:
            resultados |= _persistir(cursor, device_id, {i: fila})
        except _ERRORES_DE_DATOS:
            cursor.execute("ROLLBACK TO SAVEPOINT evento")
            resultados[i] = _rechazo(fila.event_id, "la base de datos no admite su contenido")
        else:
            cursor.execute("RELEASE SAVEPOINT evento")
    return resultados


def _columnas(fila: Fila) -> tuple:
    e = fila.evento
    return (
        fila.event_id, e.device_id, e.sequence_number, e.timestamp, e.signal_type.value,
        e.source_type.value, Json(e.payload), e.schema_version, fila.reintentos,
    )


def _hash_contenido(evento: TelemetryEvent) -> bytes:
    """Hash del evento, sin metadatos de envío: igual en todos los reintentos."""
    return hashlib.sha256(json.dumps(evento.model_dump(mode="json"), sort_keys=True).encode()).digest()


def _rechazo(event_id, motivo: str) -> dict:
    return {
        "event_id": event_id if event_id is not None else "desconocido",
        "status": "rejected",
        "error": f"evento inválido: {motivo}",
    }


def _texto_seguro(texto: str) -> str:
    """El contenido de un evento rechazado es texto arbitrario del cliente."""
    return texto.replace("\x00", "")[:300]
