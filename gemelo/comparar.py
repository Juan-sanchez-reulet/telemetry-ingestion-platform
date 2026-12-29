"""Compara una reproducción con su simulación, leyendo ambas de la API.

    ATLAS_CLAVE_OPERADOR=… python -m gemelo.comparar --dispositivo coche-a --inicio 2027-01-04T10:00:00+00:00

Hace falta una clave de operador: cada dispositivo solo puede leer lo suyo.
"""
import argparse
import json
import os
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import requests

from gemelo.alinear import DESFASE_MAXIMO, comparar

PAGINA = 1000


def leer_reproduccion(url: str, clave: str, device_id: str, inicio: datetime, horas: float) -> dict[str, list[dict]]:
    """Eventos de esa reproducción, por grabación."""
    replay = inicio.astimezone(timezone.utc).isoformat()
    # El reloj del dispositivo puede ir adelantado o atrasado.
    margen = timedelta(seconds=DESFASE_MAXIMO)
    por_grabacion, offset = defaultdict(list), 0
    while True:
        r = requests.get(f"{url}/events", headers={"X-Api-Key": clave}, timeout=30, params={
            "device_id": device_id, "from_": (inicio - margen).isoformat(),
            "to": (inicio + timedelta(hours=horas) + margen).isoformat(), "limit": PAGINA, "offset": offset})
        r.raise_for_status()
        eventos = r.json()["events"]
        for e in eventos:
            if e["payload"].get("replay") == replay:
                por_grabacion[e["payload"]["recording"]].append(e)
        if len(eventos) < PAGINA:
            return por_grabacion
        offset += PAGINA


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dispositivo", required=True, help="el real; el simulado es <dispositivo>-sim")
    parser.add_argument("--inicio", required=True, type=datetime.fromisoformat, help="el que mostró `reproducir`")
    parser.add_argument("--horas", type=float, default=3, help="duración máxima de la reproducción")
    parser.add_argument("--url", default="http://localhost:8001")
    parser.add_argument("--json", action="store_true", help="resultado completo")
    args = parser.parse_args()

    clave = os.environ["ATLAS_CLAVE_OPERADOR"]
    reales = leer_reproduccion(args.url, clave, args.dispositivo, args.inicio, args.horas)
    simulados = leer_reproduccion(args.url, clave, f"{args.dispositivo}-sim", args.inicio, args.horas)
    if not reales or not simulados:
        raise SystemExit("No hay datos de los dos. ¿Está el consumidor en marcha? ¿Es ese el inicio?")

    resultados = {}
    for grabacion in sorted(reales.keys() | simulados.keys()):
        lado_real, lado_simulado = reales.get(grabacion, []), simulados.get(grabacion, [])
        origen = min(datetime.fromisoformat(e["timestamp"]).timestamp() for e in lado_real + lado_simulado)
        resultados[grabacion] = comparar(lado_real, lado_simulado, origen)
    if args.json:
        print(json.dumps(resultados, indent=2))
        return
    for grabacion, r in resultados.items():
        reloj = r["reloj"]
        print(f"\n{grabacion}  cobertura {r['cobertura']:.1%}")
        print("  reloj: " + (f"desfase {1000 * reloj['desfase_s']:+.1f} ms, deriva {1e6 * reloj['deriva']:+.0f} ppm"
                             if reloj else "no se puede estimar; se compara sin corregir"))
        if r["retraso_respuesta_s"] is not None:
            print(f"  el coche real responde {1000 * r['retraso_respuesta_s']:+.0f} ms respecto al simulado")
        for s, d in r["diferencias"].items():
            print(f"  {s:14} sesgo {d['sesgo']:+8.3f}  rmse {d['rmse']:7.3f}  p95 {d['p95']:7.3f}  máx {d['max']:7.3f}")
        if r["ruedas_desvio_pct"]:
            print("  ruedas en recta: " + ", ".join(f"{w} {d:+.2f} %" for w, d in r["ruedas_desvio_pct"].items()))
        if r["senales_ausentes"]:
            print(f"  el coche no mide: {', '.join(r['senales_ausentes'])}")


if __name__ == "__main__":
    main()
