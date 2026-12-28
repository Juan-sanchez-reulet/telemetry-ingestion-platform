"""Falsas alarmas y fallos no detectados con viajes reales, tal como los vería el analizador.

    python benchmarks/bench_anomalias.py      # necesita python -m gemelo.dataset

Solo viajes que no ajustaron el simulador. La primera mitad de cada grupo sirvió
para elegir los umbrales; la segunda es la que cuenta.

Como referencia, un método sencillo sin simulador: comparar cada rueda con la media
de las cuatro. Su umbral se elige con la misma regla, el más alto que no deja pasar
ninguna rueda baja en la primera mitad.
"""
import json
import sys
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np

RAIZ = Path(__file__).parent.parent
sys.path.insert(0, str(RAIZ))
sys.path.insert(0, str(RAIZ / "benchmarks"))

from bench_alineacion import INICIO, _api  # noqa: E402
from gemelo.alinear import comparar  # noqa: E402
from gemelo.anomalias import VIAJES_RUEDA, detectar  # noqa: E402
from gemelo.calibrar import AJUSTE, COCHES, SOLO_EVALUAR  # noqa: E402
from gemelo.dataset import grabaciones, leer  # noqa: E402
from gemelo.reproducir import gemelo, ventanas  # noqa: E402
from gemelo.simulador import RUEDAS, cargar  # noqa: E402
from shared.telemetry_event import SourceType  # noqa: E402

SALIDA = RAIZ / "benchmarks" / "resultados" / "anomalias.json"


def _comparar(senales, parametros, **reloj):
    azar = np.random.default_rng(0)
    return comparar(_api(ventanas(senales, "v", "r", SourceType.REPLAY, INICIO, **reloj), 0, azar),
                    _api(ventanas(gemelo(senales, parametros), "v", "s", SourceType.SIMULATED, INICIO), 0, azar), INICIO)


def sin_simulador(senales):
    """Desviación de cada rueda respecto a la media de las cuatro, en recta."""
    ruedas = np.array([senales[r] for r in RUEDAS])
    media = ruedas.mean(axis=0)
    recta = (media > 20) & (np.abs(senales["steering_deg"]) < 1)
    medianas = 100 * (np.median(ruedas[:, recta] / media[recta], axis=1) - 1)
    return {r.split("_")[1]: float(m) for r, m in zip(RUEDAS, medianas)}


def viaje(tarea):
    coche, grupo, ruta = tarea
    senales, p = leer(ruta), cargar(coche)
    normal = _comparar(senales, p)
    tarde = _comparar(senales, p, desfase=0.1)
    giro = senales["yaw_rate_dps"]
    lento = _comparar({**senales, "yaw_rate_dps": np.concatenate([np.full(10, giro[0]), giro[:-10]])}, p)
    for r in (normal, tarde, lento):
        r.pop("traza")
    # Los mismos viajes que puede medir el detector.
    normal["sencillo"] = sin_simulador(senales) if normal["ruedas_desvio_pct"] else None
    return grupo, normal, tarde, lento


def main():
    tareas = []
    for coche, grupos in COCHES.items():
        for g in grupos + SOLO_EVALUAR.get(coche, []):
            rutas = grabaciones(f"{g}_[0-9]*")
            tareas += [(coche, g, r) for r in rutas[int(len(rutas) * AJUSTE) if g in grupos else 0:]]
    with ProcessPoolExecutor() as procesos:
        viajes = list(procesos.map(viaje, tareas, chunksize=4))
    por_grupo = defaultdict(list)
    for grupo, *resultados in viajes:
        por_grupo[grupo].append(resultados)

    conteo = defaultdict(lambda: [0, 0])  # clave -> [avisos, casos]

    def contar(clave, si):
        conteo[clave][0] += bool(si)
        conteo[clave][1] += 1

    sencillos = defaultdict(list)  # (mitad, rueda baja) -> desviación mayor de cada terna
    for grupo, resultados in por_grupo.items():
        baja = grupo.split("_")[3].lower() if grupo.startswith("reduced") else None
        estilo, corte = grupo.rsplit("_", 1)[1], len(resultados) // 2
        for mitad, parte in (("elegir", resultados[:corte]), ("evaluar", resultados[corte:])):
            medidos = [n["sencillo"] for n, _, _ in parte if n["sencillo"]]
            for i in range(VIAJES_RUEDA - 1, len(medidos)):
                terna = medidos[i - VIAJES_RUEDA + 1:i + 1]
                sencillos[mitad, bool(baja)].append(max(np.median([v[r] for v in terna]) for r in terna[0]))
            previas = []
            for normal, tarde, lento in parte:
                avisos = {a["tipo"]: a for a in detectar(normal, previas)}
                if normal["ruedas_desvio_pct"]:
                    if len(previas) >= VIAJES_RUEDA - 1:
                        aviso = avisos.get("rueda_baja") or avisos.get("revisar_rueda")
                        seguro = "rueda_baja" in avisos
                        for nivel, si in (("revisar o baja", bool(aviso)), ("baja", seguro)):
                            contar((mitad, f"{nivel}: {'rueda baja' if baja else 'coche sano'}", estilo), si)
                        if baja and aviso:
                            contar((mitad, "señala la rueda correcta", estilo), aviso["rueda"] == baja)
                    previas = [normal["ruedas_desvio_pct"], *previas]
                if normal["reloj"]:
                    contar((mitad, "reloj, falsa alarma", "todos"), "reloj_desajustado" in avisos)
                if normal["retraso_respuesta_s"] is not None:
                    contar((mitad, "respuesta, falsa alarma", "todos"), "respuesta_anomala" in avisos)
                contar((mitad, "reloj +100 ms detectado", "todos"), any(a["tipo"] == "reloj_desajustado" for a in detectar(tarde)))
                contar((mitad, "respuesta +100 ms detectada", "todos"), any(a["tipo"] == "respuesta_anomala" for a in detectar(lento)))
    umbral = np.floor(min(sencillos["elegir", True]) * 100) / 100
    for (mitad, baja), valores in sencillos.items():
        clave = (mitad, f"sin simulador (> {umbral:.2f} %): {'rueda baja' if baja else 'coche sano'}", "todos")
        conteo[clave] = [int(sum(v > umbral for v in valores)), len(valores)]
    salida = [{"mitad": m, "medida": q, "estilo": e, "avisos": a, "casos": n} for (m, q, e), (a, n) in sorted(conteo.items())]
    for f in salida:
        print(f"{f['mitad']:8} {f['medida']:42} {f['estilo']:6} {f['avisos']:4} de {f['casos']}")
    SALIDA.write_text(json.dumps(salida, indent=2, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
