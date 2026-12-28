"""Modelo sencillo de un coche: qué debería medir dados el volante y la velocidad.

Entradas: ángulo de las ruedas delanteras y velocidad media de las cuatro.
Salidas: velocidad de giro, aceleración lateral y velocidad de cada rueda.

La velocidad de giro, la aceleración y el reparto entre ruedas nunca entran: son
lo que se compara. Entregarlas haría que el simulador acertara siempre.
"""
import json
from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np

from gemelo.dataset import DT

G = 9.81
PARAMETROS = Path(__file__).parent / "parametros.json"
RUEDAS = ("wheel_fl_kmh", "wheel_fr_kmh", "wheel_rl_kmh", "wheel_rr_kmh")
VELOCIDAD_MINIMA = 3.0  # m/s. Por debajo, los sensores de rueda apenas informan


@dataclass(frozen=True)
class Parametros:
    batalla: float  # m efectivos entre ejes (absorbe el error de escala del ángulo)
    subviraje: float  # s²/m: cuánto menos gira al aumentar la velocidad
    cero_volante: float  # grados que marca el sensor yendo recto
    retraso: int  # muestras entre mover el volante y empezar a girar
    inercia: float  # s que tarda en completar el giro
    via: float  # m entre las ruedas de un mismo eje
    ganancia_lateral: float  # el balanceo de la carrocería aumenta lo que mide el sensor
    cero_lateral: float  # g que marca el sensor yendo recto
    ruedas: tuple[float, float, float, float]  # radio relativo de cada una, coche sano


def _responder(x: np.ndarray, retraso: int, inercia: float) -> np.ndarray:
    """Retraso puro y respuesta gradual de primer orden."""
    if retraso:
        x = np.concatenate([np.full(min(retraso, len(x)), x[0]), x[:-retraso]])
    if not inercia:
        return x
    a, estado, salida = DT / (inercia + DT), x[0], np.empty_like(x)
    for i, valor in enumerate(x):
        estado += a * (valor - estado)
        salida[i] = estado
    return salida


def entradas(senales: dict) -> tuple[np.ndarray, np.ndarray]:
    return senales["steering_deg"], np.mean([senales[r] for r in RUEDAS], axis=0)


def _reparto(giro: np.ndarray, v: np.ndarray, batalla: float, via: float) -> np.ndarray:
    """Velocidad de cada rueda respecto a la media: en curva, las de fuera recorren más."""
    curvatura = np.where(v > 1, giro / np.maximum(v, 1), 0)
    izquierda, derecha = 1 - curvatura * via / 2, 1 + curvatura * via / 2
    delante = curvatura * batalla
    k = np.array([np.hypot(izquierda, delante), np.hypot(derecha, delante), izquierda, derecha])
    return k / k.mean(axis=0)


def simular(volante_deg: np.ndarray, velocidad_kmh: np.ndarray, p: Parametros) -> dict[str, np.ndarray]:
    v = velocidad_kmh / 3.6
    angulo = np.radians(volante_deg - p.cero_volante)
    giro = _responder(v * angulo / (p.batalla + p.subviraje * v * v), p.retraso, p.inercia)
    ruedas = _reparto(giro, v, p.batalla, p.via) * np.array(p.ruedas)[:, None] * velocidad_kmh
    return {
        "yaw_rate_dps": np.degrees(giro),
        "accel_lat_g": p.ganancia_lateral * v * giro / G + p.cero_lateral,
        **dict(zip(RUEDAS, ruedas)),
    }


def ajustar(viajes: list[dict]) -> Parametros:
    """Parámetros que mejor explican `viajes`, de un coche sano."""
    datos = []
    for senales in viajes:
        volante, kmh = entradas(senales)
        datos.append((volante, kmh, kmh / 3.6, np.radians(senales["yaw_rate_dps"])))
    moviendo = [v > VELOCIDAD_MINIMA for _, _, v, _ in datos]
    v = np.concatenate([d[2][m] for d, m in zip(datos, moviendo)])
    giro = np.concatenate([d[3][m] for d, m in zip(datos, moviendo)])

    # v·(ángulo − cero) = giro·(batalla + subviraje·v²) es lineal en las tres
    # incógnitas para cada retraso e inercia, así que solo se prueban esos dos.
    A = np.c_[giro, v * v * giro, v]
    mejor = None
    for inercia in np.arange(0, 0.13, 0.03):
        for retraso in range(0, 15):
            angulo = np.concatenate([
                _responder(np.radians(d[0]), retraso, inercia)[m] for d, m in zip(datos, moviendo)])
            x = np.linalg.lstsq(A, v * angulo, rcond=None)[0]
            previsto = v * (angulo - x[2]) / (x[0] + x[1] * v * v)
            error = np.mean((previsto - giro) ** 2)
            if mejor is None or error < mejor[0]:
                mejor = (error, x, retraso, inercia)
    _, (batalla, subviraje, cero), retraso, inercia = mejor

    lateral = np.concatenate([s["accel_lat_g"][m] for s, m in zip(viajes, moviendo)])
    ganancia_lateral, cero_lateral = np.polyfit(v * giro / G, lateral, 1)
    ruedas = np.concatenate([np.array([s[r] for r in RUEDAS])[:, m] for s, m in zip(viajes, moviendo)], axis=1)
    # Derecha menos izquierda, en el eje trasero, es giro · vía.
    via = np.polyfit(giro, (ruedas[3] - ruedas[2]) / 3.6, 1)[0]
    relativas = np.median(ruedas / ruedas.mean(axis=0) / _reparto(giro, v, batalla, via), axis=1)
    return Parametros(
        *(round(float(x), 5) for x in (batalla, subviraje, np.degrees(cero))),
        retraso, round(float(inercia), 3),
        *(round(float(x), 5) for x in (via, ganancia_lateral, cero_lateral)),
        tuple(round(float(x), 6) for x in relativas),
    )


def guardar(coches: dict[str, Parametros]) -> None:
    PARAMETROS.write_text(json.dumps({c: asdict(p) for c, p in coches.items()}, indent=2) + "\n")


def cargar(coche: str) -> Parametros:
    datos = json.loads(PARAMETROS.read_text())[coche]
    return Parametros(**{**datos, "ruedas": tuple(datos["ruedas"])})
