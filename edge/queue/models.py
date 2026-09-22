from dataclasses import dataclass
from shared.telemetry_event import TelemetryEvent


@dataclass
class EventoPendiente:
    evento: TelemetryEvent
    retry_count: int

    