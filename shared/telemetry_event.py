from pydantic import BaseModel,Field,field_validator
from uuid import UUID
from enum import Enum
import json
import math

class SignalType(str, Enum):
    GPS = "gps"
    IMU = "imu"
    TEMPERATURE = "temperature"
    VEHICLE_DYNAMICS = "vehicle_dynamics"

class SourceType(str, Enum):
    OBD = "obd"
    CAMERA = "camera"
    ESP32 = "esp32"
    SIMULATED = "simulated"
    REPLAY = "replay"  # datos reales grabados que se reproducen


MAX_MUESTRAS = 200


def validar_ventana(payload: dict) -> None:
    """Contrato de `vehicle_dynamics`: una ventana de muestras seguidas (ADR 009).

    `signals` trae una lista por señal, todas igual de largas. Una señal que el
    coche no mide se omite: rellenarla con ceros parecería una medida.
    """
    dt, senales = payload.get("dt"), payload.get("signals")
    if not _es_numero(dt) or dt <= 0:
        raise ValueError("dt debe ser un número positivo de segundos")
    if not isinstance(senales, dict) or not senales:
        raise ValueError("signals debe contener al menos una señal")
    if not all(isinstance(muestras, list) for muestras in senales.values()):
        raise ValueError("cada señal debe ser una lista de muestras")
    largos = {len(muestras) for muestras in senales.values()}
    if len(largos) != 1 or not 1 <= largos.pop() <= MAX_MUESTRAS:
        raise ValueError(f"todas las señales deben tener las mismas muestras, entre 1 y {MAX_MUESTRAS}")
    if not all(_es_numero(m) for muestras in senales.values() for m in muestras):
        raise ValueError("las muestras deben ser números finitos")


def _es_numero(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


class TelemetryEvent(BaseModel):
    event_id: UUID
    device_id : str
    sequence_number : int = Field(ge=1, le=2_147_483_647)  # INTEGER en Postgres
    timestamp : float = Field(gt=0)
    signal_type : SignalType
    source_type : SourceType
    payload : dict
    schema_version: int = Field(default=1, ge=1)
    
    @field_validator("device_id")
    @classmethod
    def device_id_no_vacio(cls, v):
        if not v or not v.strip():
            raise ValueError("device_id no puede estar vacío")
        return v

    @field_validator("payload")
    @classmethod
    def payload_valido(cls, v, info):
        if not v:
            raise ValueError("payload no puede estar vacío")
        if info.data.get("signal_type") == SignalType.VEHICLE_DYNAMICS:
            validar_ventana(v)
        try:
            json.dumps(v)
        except TypeError:
            raise ValueError("payload debe ser serializable a JSON")
        return v
    