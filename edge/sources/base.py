from abc import ABC, abstractmethod
from shared.telemetry_event import TelemetryEvent


class SensorSource(ABC):
    """Contrato que toda fuente de telemetría debe cumplir."""

    @abstractmethod
    def read(self) -> TelemetryEvent:
        """Produce el siguiente TelemetryEvent disponible."""
        raise NotImplementedError