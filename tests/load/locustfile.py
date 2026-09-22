from itertools import cycle
from locust import HttpUser, task, between
from uuid import uuid4
import time

DISPOSITIVOS = [("rover-01", "clave-secreta-123")] + [
    (f"rover-{i:02d}", f"clave-rover-{i:02d}") for i in range(2, 21)
]

# Round-robin en vez de random.choice: con pocos devices y muchos usuarios
# virtuales, una asignación al azar concentra usuarios en el mismo device y
# dispara el rate limit (60/min por API key) antes de acercarse a la
# capacidad real del backend — un artefacto del test, no del sistema.
_pool_dispositivos = cycle(DISPOSITIVOS)


class DispositivoSimulado(HttpUser):
    wait_time = between(1, 2)

    def on_start(self):
        # Cada usuario virtual de Locust "es" un dispositivo fijo durante toda su vida,
        # no cambia de identidad entre peticiones.
        self.device_id, self.api_key = next(_pool_dispositivos)

    @task
    def enviar_batch(self):
        eventos = [
            {
                "event_id": str(uuid4()),
                "device_id": self.device_id,
                "sequence_number": 1,
                "timestamp": time.time(),
                "signal_type": "gps",
                "source_type": "simulated",
                "payload": {"lat": 40.4, "lon": -3.7},
                "schema_version": 1,
            }
        ]
        self.client.post(
            "/events/batch",
            json={"events": eventos},
            headers={"X-Api-Key": self.api_key},
        )