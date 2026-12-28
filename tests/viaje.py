"""Un viaje inventado: los tests no necesitan el dataset, que no está en el repositorio."""
from datetime import datetime, timezone

import numpy as np

from gemelo.dataset import DT
from gemelo.simulador import Parametros, RUEDAS, simular

COCHE = Parametros(
    batalla=2.7, subviraje=0.004, cero_volante=0.05, retraso=8, inercia=0.03, via=1.6,
    ganancia_lateral=1.07, cero_lateral=-0.01, ruedas=(1.002, 1.001, 0.999, 0.998))
INICIO = 1_800_000_000.0


def conducir(segundos=80, coche=COCHE, semilla=0, volante_minimo=5.0) -> dict:
    """Lo que mediría `coche` con un volante irregular y velocidad variable, con ruido."""
    azar = np.random.default_rng(semilla)
    t = np.arange(round(segundos / DT)) * DT
    fases = azar.uniform(0, 2 * np.pi, 3)
    volante = volante_minimo * sum(np.sin(2 * np.pi * f * t + a) for f, a in zip((0.07, 0.19, 0.31), fases)) / 1.5
    velocidad = 40 + 10 * np.sin(2 * np.pi * t / 60)
    senales = simular(volante, velocidad, coche)
    # `simular` conserva la media de las ruedas salvo por el radio relativo de cada una.
    senales = {**senales, "steering_deg": volante}
    senales["yaw_rate_dps"] = senales["yaw_rate_dps"] + azar.normal(0, 0.05, len(t))
    for r in RUEDAS:
        senales[r] = senales[r] + azar.normal(0, 0.01, len(t))
    return senales


def como_api(eventos) -> list[dict]:
    """Los eventos tal como los devuelve GET /events."""
    return [{**e.model_dump(mode="json"), "timestamp": datetime.fromtimestamp(e.timestamp, timezone.utc).isoformat()}
            for e in eventos]
