"""Ajusta el simulador a cada coche y lo evalúa con viajes que no ha visto.

    python -m gemelo.calibrar
"""
import json
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np

from gemelo.dataset import grabaciones, leer
from gemelo.simulador import RUEDAS, ajustar, entradas, guardar, simular

RESULTADOS = Path(__file__).parent.parent / "benchmarks" / "resultados" / "simulador.json"

# De los viajes de cada grupo, el primer 60 % ajusta y el resto evalúa. Se corta
# por orden y no al azar: grabaciones seguidas son del mismo recorrido y se parecen.
#
# D es el coche de las pruebas con pasajeros y con ruedas bajas. Los autores no
# dicen cuál es; por su batalla efectiva no es A ni B. Se ajusta solo con viajes
# con pasajeros, de modo que las ruedas bajas son datos nuevos y anómalos.
COCHES = {
    "A": ["VehicleA_calm", "VehicleA_city", "VehicleA_aggr"],
    "B": ["VehicleB_calm", "VehicleB_city", "VehicleB_aggr"],
    "D": [f"passanger_{r}_{e}" for r in ("FR", "RL", "RR") for e in ("calm", "city", "aggr")],
}
SOLO_EVALUAR = {"D": [f"passangers_full_{e}" for e in ("calm", "city", "aggr")] + [f"reduced_tire_pressure_{r}_{e}" for r in ("FL", "FR", "RL", "RR") for e in ("calm", "city", "aggr")]}
AJUSTE = 0.6


def evaluar(viajes: list[dict], p) -> dict:
    """Error por señal con el coche en marcha, y cuánto varía la señal como referencia."""
    pares = {s: ([], []) for s in ("yaw_rate_dps", "accel_lat_g")}
    desvio = []
    for senales in viajes:
        volante, kmh = entradas(senales)
        previsto = simular(volante, kmh, p)
        m = kmh > 11
        for s, (reales, simulados) in pares.items():
            reales.append(senales[s][m])
            simulados.append(previsto[s][m])
        recto = (kmh > 20) & (np.abs(volante - p.cero_volante) < 1)
        desvio.append([100 * (senales[r] / previsto[r] - 1)[recto] for r in RUEDAS])
    salida = {}
    for s, (reales, simulados) in pares.items():
        real, simulado = np.concatenate(reales), np.concatenate(simulados)
        salida[s] = {"rmse": round(float(np.sqrt(np.mean((real - simulado) ** 2))), 4),
                     "desviacion_tipica_real": round(float(real.std()), 4)}
    salida["rueda_desvio_mediano_pct"] = dict(zip(("fl", "fr", "rl", "rr"), (
        round(float(np.median(np.concatenate(d))), 3) for d in zip(*desvio))))
    return salida


def _coche(coche: str):
    grupos = {g: [leer(r) for r in grabaciones(f"{g}_[0-9]*")] for g in COCHES[coche] + SOLO_EVALUAR.get(coche, [])}
    corte = {g: int(len(v) * AJUSTE) if g in COCHES[coche] else 0 for g, v in grupos.items()}
    p = ajustar([s for g, v in grupos.items() for s in v[:corte[g]]])
    return coche, p, {g: {"viajes_nuevos": len(v) - corte[g], **evaluar(v[corte[g]:], p)} for g, v in grupos.items()}


def main() -> None:
    with ProcessPoolExecutor() as procesos:
        salidas = list(procesos.map(_coche, COCHES))
    guardar({coche: p for coche, p, _ in salidas})
    RESULTADOS.write_text(json.dumps({c: r for c, _, r in salidas}, indent=2) + "\n")
    for coche, p, resultados in salidas:
        print(coche, p)
        for grupo, r in resultados.items():
            print(f"  {grupo:32} giro {r['yaw_rate_dps']['rmse']:.2f} de {r['yaw_rate_dps']['desviacion_tipica_real']:5.2f} °/s"
                  f"  lateral {r['accel_lat_g']['rmse']:.3f} de {r['accel_lat_g']['desviacion_tipica_real']:.3f} g"
                  f"  ruedas % {r['rueda_desvio_mediano_pct']}")


if __name__ == "__main__":
    main()
