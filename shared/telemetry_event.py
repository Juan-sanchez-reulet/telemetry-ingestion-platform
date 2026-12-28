from pydantic import BaseModel,Field,field_validator
from uuid import UUID
from enum import Enum
import json

class SignalType(str, Enum):
    GPS = "gps"
    IMU = "imu"
    TEMPERATURE = "temperature"
class SourceType(str, Enum):
    OBD = "obd"
    CAMERA = "camera"
    ESP32 = "esp32"
    SIMULATED = "simulated"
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
    def payload_valido(cls, v):
        if not v:
            raise ValueError("payload no puede estar vacío")
        try:
            json.dumps(v)
        except TypeError:
            raise ValueError("payload debe ser serializable a JSON")
        return v
    