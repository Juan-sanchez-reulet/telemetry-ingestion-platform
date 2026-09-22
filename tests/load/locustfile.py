from locust import HttpUser, task, between
from uuid import uuid4
import time
import random

DISPOSITIVOS = [
    ("rover-01", "clave-rover-01"),
    ("rover-02", "clave-rover-02"),
    ("rover-03", "clave-rover-03"),
    ("rover-04", "clave-rover-04"),
    ("rover-05", "clave-rover-05"),
]


class DispositivoSimulado(HttpUser):
    wait_time = between(1, 2)

    def on_start(self):
        # Cada usuario virtual de Locust "es" un dispositivo fijo durante toda su vida,
        # no cambia de identidad entre peticiones.
        self.device_id, self.api_key = random.choice(DISPOSITIVOS)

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