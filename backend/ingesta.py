"""Validación de un batch en la API: qué se publica y qué se rechaza."""
import json
import time

from pydantic import ValidationError

from backend.broker import TOPIC_EVENTOS, mensaje_auditoria
from shared.telemetry_event import TelemetryEvent

ACCION = "POST /events/batch"

MAX_PAYLOAD_BYTES = 64 * 1024  # Redpanda rechaza mensajes de más de 1 MB
TIMESTAMP_MAXIMO = 253_402_300_800  # año 10000: más allá, Postgres o Python fallan al leerlo
ENTERO_MAXIMO = 2**31 - 1  # INTEGER en Postgres


def preparar_batch(crudos: list[dict], device_id: str) -> tuple[list[tuple], list[dict]]:
    """Devuelve (mensajes para Redpanda, resultados en el orden recibido).

    La identidad sale de la clave (`device_id`). El campo del evento es opcional
    y solo se contrasta: si no coincide, algo está mal configurado o alguien
    intenta escribir en nombre de otro.
    """
    recibido = time.time()
    mensajes, resultados = [], []
    for crudo in crudos:
        event_id = crudo.get("event_id")
        declarado = crudo.get("device_id", device_id)
        if declarado != device_id:
            resultados.append(_rechazo(event_id, "device_id no corresponde a la clave usada"))
            mensajes.append(mensaje_auditoria(
                device_id, ACCION, "identity_mismatch", f"{event_id}: declara {declarado}"))
            continue
        motivo, evento, reintentos = _validar(crudo, device_id)
        if motivo:
            resultado = _rechazo(event_id, motivo)
            resultados.append(resultado)
            mensajes.append(mensaje_auditoria(
                device_id, ACCION, "rejected", f"{resultado['event_id']}: {resultado['error']}"))
            continue
        # La clave decide la partición: todos los eventos de un device van a la
        # misma y se consumen en el orden en que se aceptaron.
        mensajes.append((TOPIC_EVENTOS, device_id, {
            "evento": evento, "recibido": recibido, "reintentos": reintentos,
        }))
        resultados.append({"event_id": evento["event_id"], "status": "accepted"})
    aceptados = sum(r["status"] == "accepted" for r in resultados)
    mensajes.append(mensaje_auditoria(
        device_id, ACCION, "accepted", f"{aceptados} de {len(resultados)} eventos aceptados"))
    return mensajes, resultados


def _validar(crudo: dict, device_id: str) -> tuple[str | None, dict | None, int]:
    try:
        modelo = TelemetryEvent.model_validate({**crudo, "device_id": device_id})
        # El payload, tal como llegó: el modo JSON cambiaría NaN por null sin avisar.
        evento = {**modelo.model_dump(mode="json", exclude={"payload"}), "payload": modelo.payload}
    except ValidationError as e:
        campos = sorted({str(error["loc"][0]) for error in e.errors() if error["loc"]})
        return f"campos inválidos: {', '.join(campos)}", None, 0
    except ValueError:  # surrogates sueltos: Pydantic no puede serializarlos
        return "campos inválidos: texto no codificable", None, 0
    try:
        reintentos = int(crudo.get("retry_count_al_llegar", 0))
        if not 0 <= reintentos <= ENTERO_MAXIMO:
            raise ValueError
    except (TypeError, ValueError, OverflowError):
        return "campos inválidos: retry_count_al_llegar", None, 0

    # Después de un 202 ya no se puede avisar al edge: todo lo que Postgres o
    # Redpanda no admitirían y se pueda detectar, se detecta aquí.
    if not evento["timestamp"] < TIMESTAMP_MAXIMO:  # así también descarta NaN
        return "campos inválidos: timestamp", None, 0
    if evento["schema_version"] > ENTERO_MAXIMO:
        return "campos inválidos: schema_version", None, 0
    try:
        texto = json.dumps(evento["payload"], allow_nan=False, ensure_ascii=False)
        tamano = len(texto.encode())
    except ValueError:  # NaN, infinitos o surrogates sueltos
        return "campos inválidos: payload", None, 0
    if "\\u0000" in texto.replace("\\\\", ""):
        return "campos inválidos: payload", None, 0
    if tamano > MAX_PAYLOAD_BYTES:
        return f"payload de más de {MAX_PAYLOAD_BYTES} bytes", None, 0
    return None, evento, reintentos


def _rechazo(event_id, motivo: str) -> dict:
    return {
        "event_id": event_id if event_id is not None else "desconocido",
        "status": "rejected",
        "error": f"evento inválido: {motivo}",
    }
