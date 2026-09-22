import random
import time
from uuid import uuid4

from edge.sources.base import SensorSource
from shared.telemetry_event import TelemetryEvent, SignalType, SourceType


class SimulatedSource(SensorSource):
    """Genera eventos GPS falsos con ruido, para desarrollo sin hardware real."""

    def __init__(self, device_id: str):
        self.device_id = device_id
        self._sequence_number = 1  # arranca en 1, según su convención ya fijada

    def read(self) -> TelemetryEvent:
        evento = TelemetryEvent(
            event_id=uuid4(),
            device_id=self.device_id,
            sequence_number=self._sequence_number,
            timestamp=time.time(),
            signal_type=SignalType.GPS,
            source_type=SourceType.SIMULATED,
            payload={
                "lat": 40.4168 + random.uniform(-0.001, 0.001),
                "lon": -3.7038 + random.uniform(-0.001, 0.001),
            },
        )
        self._sequence_number += 1
        return evento