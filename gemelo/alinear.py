"""Pone la serie real y la simulada en el mismo reloj y mide en qué se diferencian.

El desfase entre relojes se calcula solo con el volante, que es la misma entrada
en los dos. Nunca con la respuesta del coche: un coche que tarda más en girar
parecería un reloj atrasado, y corregirlo borraría la diferencia que se busca.
"""
from datetime import datetime

import numpy as np

from gemelo.dataset import DT
from gemelo.simulador import RUEDAS

COMUN = "steering_deg"
DESFASE_MAXIMO = 2.0  # s que se buscan a cada lado
BLOQUE = 20.0  # s de cada estimación local
VOLANTE_MINIMO = 0.3  # grados de desviación típica: en recta no hay nada que alinear
CONCORDANCIA_MINIMA = 0.98
RETRASO_MAXIMO = 0.5  # s que se buscan entre las dos respuestas, ya alineadas
BLOQUE_MINIMO = 5.0  # s con datos para estimar un bloque
RECTA_MINIMA = 3.0  # s en línea recta para medir las ruedas
PASO_TRAZA = 0.1  # s entre los puntos de la traza para dibujar


def serie(eventos: list[dict], origen: float) -> tuple[np.ndarray, dict[str, np.ndarray]]:
    """Une las ventanas en una serie según el reloj de quien las midió.

    Los tiempos son segundos desde `origen`. Lo que falta no aparece: no se
    inventan muestras en los huecos.
    """
    if not eventos:
        return np.empty(0), {}
    ordenados = sorted({e["event_id"]: e for e in eventos}.values(), key=lambda e: e["timestamp"])
    tiempos, senales = [], {}
    for e in ordenados:
        dt, muestras = e["payload"]["dt"], e["payload"]["signals"]
        n = len(next(iter(muestras.values())))
        tiempos.append(datetime.fromisoformat(e["timestamp"]).timestamp() - origen + np.arange(n) * dt)
        for s in muestras:
            senales.setdefault(s, None)
    for s in senales:
        # Una señal que falta en una ventana queda como NaN en ella.
        senales[s] = np.concatenate([
            np.asarray(e["payload"]["signals"].get(s, np.full(len(t), np.nan)), dtype=float)
            for e, t in zip(ordenados, tiempos)])
    return np.concatenate(tiempos), senales


def paso(tiempos: np.ndarray) -> float:
    """Segundos entre muestras. Cada fuente mide a su ritmo; los huecos son pocos."""
    return float(np.median(np.diff(tiempos))) if len(tiempos) > 1 else DT


def en(t: np.ndarray, tiempos: np.ndarray, valores: np.ndarray) -> np.ndarray:
    """Interpola `valores` en los instantes `t`, sin cruzar huecos ni extrapolar."""
    if len(tiempos) < 2:
        return np.full(len(t), np.nan)
    i = np.clip(np.searchsorted(tiempos, t, side="right"), 1, len(tiempos) - 1)
    salida = np.interp(t, tiempos, valores)
    hueco = tiempos[i] - tiempos[i - 1] > 1.5 * paso(tiempos)
    fuera = (t < tiempos[0] - 1e-6) | (t > tiempos[-1] + 1e-6)
    return np.where(hueco | fuera, np.nan, salida)


def _correlaciones(a: np.ndarray, b: np.ndarray) -> float:
    m = np.isfinite(a) & np.isfinite(b)
    if m.sum() < max(100, len(a) // 2) or a[m].std() == 0 or b[m].std() == 0:
        return -1.0
    return float(np.corrcoef(a[m], b[m])[0, 1])


def _mejor_desplazamiento(t, valores, t2, valores2, limite: float) -> tuple[float, float]:
    """(segundos que hay que sumar a `t` para leer lo mismo en la serie 2, correlación)."""
    grueso = np.arange(-limite, limite + DT / 2, 5 * DT)
    centro = max(grueso, key=lambda d: _correlaciones(valores, en(t + d, t2, valores2)))
    fino = centro + np.arange(-6, 7) * DT
    c = np.array([_correlaciones(valores, en(t + d, t2, valores2)) for d in fino])
    k = int(c.argmax())
    if 0 < k < len(fino) - 1 and c[k - 1] > -1 and c[k + 1] > -1:
        # Vértice de la parábola: precisión por debajo de una muestra.
        curva = c[k - 1] - 2 * c[k] + c[k + 1]
        if curva < 0:
            return float(fino[k] + DT * (c[k - 1] - c[k + 1]) / (2 * curva)), float(c[k])
    return float(fino[k]), float(c[k])


def estimar_reloj(real, simulada) -> dict | None:
    """Desfase y deriva del reloj real respecto al simulado, o None si no se puede saber.

    Cada bloque de 20 s da una estimación. Una recta sobre ellas separa el desfase
    (constante) de la deriva (un reloj que va más rápido que el otro).
    """
    (tr, sr), (ts, ss) = real, simulada
    if not len(tr) or not len(ts) or COMUN not in sr or COMUN not in ss:
        return None
    centros, desplazamientos = [], []
    for inicio in np.arange(tr[0], tr[-1], BLOQUE):
        m = (tr >= inicio) & (tr < inicio + BLOQUE)
        if m.sum() < BLOQUE_MINIMO / paso(tr) or np.nanstd(sr[COMUN][m]) < VOLANTE_MINIMO:
            continue
        d, concordancia = _mejor_desplazamiento(tr[m], sr[COMUN][m], ts, ss[COMUN], DESFASE_MAXIMO)
        if concordancia >= CONCORDANCIA_MINIMA and abs(d) < DESFASE_MAXIMO:
            centros.append(tr[m].mean())
            desplazamientos.append(d)
    if not centros:
        return None
    x, y = np.array(centros), -np.array(desplazamientos)
    # Con pocos bloques, una recta convertiría el ruido en deriva.
    if len(x) >= 3:
        pendiente = float(np.median([(y[j] - y[i]) / (x[j] - x[i]) for i in range(len(x)) for j in range(i + 1, len(x))]))
    else:
        pendiente = 0.0
    corte = float(np.median(y - pendiente * x))
    return {"desfase_s": corte, "deriva": pendiente, "bloques": len(x),
            "desfase_medio_s": corte + pendiente * float((tr[0] + tr[-1]) / 2),
            "dispersion_s": float(np.median(np.abs(y - corte - pendiente * x)))}


def _desvio_ruedas(real: dict, simulado: dict, dt: float) -> dict | None:
    """Cuánto más rápido gira cada rueda de lo previsto, en %, solo en línea recta.

    En curva, el error del modelo es mayor que el efecto de una rueda baja.
    """
    if COMUN not in real or not all(r in real and r in simulado for r in RUEDAS):
        return None
    velocidad = np.mean([real[r] for r in RUEDAS], axis=0)
    razones = np.array([real[r] / np.where(simulado[r] > 1, simulado[r], np.nan) for r in RUEDAS])
    recta = (velocidad > 20) & (np.abs(real[COMUN]) < 1) & np.isfinite(razones).all(axis=0)
    if recta.sum() < RECTA_MINIMA / dt:
        return None
    medianas = 100 * (np.median(razones[:, recta], axis=1) - 1)
    return {r.split("_")[1]: round(float(m), 4) for r, m in zip(RUEDAS, medianas)}


def _lista(valores: np.ndarray, cada: int) -> list:
    return [round(float(v), 2) if np.isfinite(v) else None for v in valores[::cada]]


def comparar(eventos_reales: list[dict], eventos_simulados: list[dict], origen: float) -> dict:
    """Diferencias por señal entre una grabación y su simulación."""
    tr, sr = serie(eventos_reales, origen)
    ts, ss = serie(eventos_simulados, origen)
    reloj = estimar_reloj((tr, sr), (ts, ss))
    # Sin una estimación fiable no se corrige nada: se dice, y se compara tal cual.
    t = tr - (reloj["desfase_s"] + reloj["deriva"] * tr) if reloj else tr

    dt = paso(tr)
    cada = max(1, round(PASO_TRAZA / dt))
    esperadas = round((max(ts[-1], t[-1]) - min(ts[0], t[0])) / dt) + 1 if len(ts) and len(t) else 0
    diferencias, comparadas, alineadas = {}, 0, {}
    for s in sorted((sr.keys() & ss.keys()) - {COMUN}):
        simulado = alineadas[s] = en(t, ts, ss[s])
        m = np.isfinite(simulado) & np.isfinite(sr[s])
        if not m.any():
            continue
        comparadas = max(comparadas, int(m.sum()))
        d = sr[s][m] - simulado[m]
        diferencias[s] = {"sesgo": float(d.mean()), "rmse": float(np.sqrt(np.mean(d ** 2))),
                          "p95": float(np.percentile(np.abs(d), 95)), "max": float(np.abs(d).max())}

    respuesta = None
    if "yaw_rate_dps" in sr and "yaw_rate_dps" in ss and np.nanstd(sr["yaw_rate_dps"]) > 1:
        d, c = _mejor_desplazamiento(t, sr["yaw_rate_dps"], ts, ss["yaw_rate_dps"], RETRASO_MAXIMO)
        if c >= CONCORDANCIA_MINIMA:
            respuesta = -d
    return {
        "reloj": reloj,
        "cobertura": min(1.0, comparadas / esperadas) if esperadas else 0.0,
        # Positivo: el coche real gira más tarde de lo previsto, con los relojes ya igualados.
        "retraso_respuesta_s": respuesta,
        "senales_ausentes": sorted(ss.keys() - sr.keys()),  # el coche no las mide y el simulador sí las predice
        "ruedas_desvio_pct": _desvio_ruedas(sr, alineadas, dt),
        "diferencias": diferencias,
        "traza": {"t": _lista(t, cada), "real": _lista(sr["yaw_rate_dps"], cada), "simulado": _lista(alineadas["yaw_rate_dps"], cada)}
        if "yaw_rate_dps" in alineadas else None,
    }
