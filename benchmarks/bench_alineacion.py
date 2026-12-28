"""Cuánto se equivoca la alineación en viajes reales, con relojes estropeados a propósito.

    python benchmarks/bench_alineacion.py      # necesita python -m gemelo.dataset

Usa solo viajes que no sirvieron para ajustar el simulador.
"""
import json
import sys
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

RAIZ = Path(__file__).parent.parent
sys.path.insert(0, str(RAIZ))

from gemelo.alinear import comparar, en, serie, _mejor_desplazamiento  # noqa: E402
from gemelo.calibrar import AJUSTE, COCHES  # noqa: E402
from gemelo.dataset import grabaciones, leer  # noqa: E402
from gemelo.reproducir import gemelo, ventanas  # noqa: E402
from gemelo.simulador import cargar  # noqa: E402
from shared.telemetry_event import SourceType  # noqa: E402

INICIO = 1_800_000_000.0
SALIDA = RAIZ / "benchmarks" / "resultados" / "alineacion.json"
# (desfase en s, deriva en ppm, fracción de eventos perdidos en cada lado)
FALLOS = [(0, 0, 0), (0.05, 0, 0), (0.05, 0, 0.1), (-0.7, 300, 0), (1.0, -500, 0.1)]


def _api(eventos, perdida, azar):
    return [{**e.model_dump(mode="json"), "timestamp": datetime.fromtimestamp(e.timestamp, timezone.utc).isoformat()}
            for e in eventos if azar.random() >= perdida]


def viaje(tarea):
    coche, ruta = tarea
    senales, azar = leer(ruta), np.random.default_rng(0)
    simulada = gemelo(senales, cargar(coche))
    mitad = len(senales["steering_deg"]) * 0.01 / 2
    filas = []
    for desfase, ppm, perdida in FALLOS:
        reales = _api(ventanas(senales, "v", "r", SourceType.REPLAY, INICIO, desfase=desfase, deriva=ppm / 1e6), perdida, azar)
        simulados = _api(ventanas(simulada, "v", "s", SourceType.SIMULATED, INICIO), perdida, azar)
        r = comparar(reales, simulados, INICIO)
        (tr, sr), (ts, ss) = serie(reales, INICIO), serie(simulados, INICIO)
        # La alternativa descartada: buscar el desfase en la respuesta del coche.
        por_giro = -_mejor_desplazamiento(tr, sr["yaw_rate_dps"], ts, ss["yaw_rate_dps"], 2.0)[0]
        sin = sr["yaw_rate_dps"] - en(tr, ts, ss["yaw_rate_dps"])
        cierto = desfase + mitad * ppm / 1e6
        filas.append({
            "fallo": [desfase, ppm, perdida],
            "error_ms": None if not r["reloj"] else 1000 * abs(r["reloj"]["desfase_s"] + mitad * r["reloj"]["deriva"] - cierto),
            "error_por_giro_ms": 1000 * abs(por_giro - cierto),
            "rmse_sin_corregir": float(np.sqrt(np.nanmean(sin ** 2))),
            "rmse": r["diferencias"]["yaw_rate_dps"]["rmse"],
        })
    return filas


def main():
    tareas = []
    for coche, grupos in COCHES.items():
        for g in grupos:
            rutas = grabaciones(f"{g}_[0-9]*")
            tareas += [(coche, r) for r in rutas[int(len(rutas) * AJUSTE):] if len(leer(r)["steering_deg"]) >= 3000]
    with ProcessPoolExecutor() as procesos:
        filas = [f for viaje_ in procesos.map(viaje, tareas) for f in viaje_]
    resumen = []
    for fallo in FALLOS:
        x = [f for f in filas if f["fallo"] == list(fallo)]
        errores = [f["error_ms"] for f in x if f["error_ms"] is not None]
        resumen.append({
            "desfase_s": fallo[0], "deriva_ppm": fallo[1], "perdida": fallo[2],
            "viajes": len(x), "estimados": len(errores),
            "error_ms": {"mediana": round(float(np.median(errores)), 2), "p95": round(float(np.percentile(errores, 95)), 2),
                         "max": round(max(errores), 2)},
            "error_por_giro_ms": {"mediana": round(float(np.median([f["error_por_giro_ms"] for f in x])), 2),
                                  "p95": round(float(np.percentile([f["error_por_giro_ms"] for f in x], 95)), 2)},
            "giro_rmse_mediano": {"sin_corregir": round(float(np.median([f["rmse_sin_corregir"] for f in x])), 3),
                                  "alineado": round(float(np.median([f["rmse"] for f in x])), 3)},
        })
        print(resumen[-1])
    SALIDA.write_text(json.dumps(resumen, indent=2) + "\n")


if __name__ == "__main__":
    main()
