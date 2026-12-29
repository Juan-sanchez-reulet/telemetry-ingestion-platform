"""Qué diferencias entre el coche real y el simulado merecen un aviso (ADR 010)."""
from collections.abc import Sequence
from statistics import median

# Un solo viaje no basta: una rueda sana llega a desviarse un 0,19 %, y una baja a
# veces solo un 0,05 %. La mediana de tres viajes seguidos separa mejor los dos casos.
VIAJES_RUEDA = 3
# Lo peor es no avisar de una rueda baja (decisión de producto). Desde el primer
# umbral se pide revisarla, aunque a veces esté sana: es el más alto que no dejó
# pasar ninguna en los viajes usados para elegirlo. Desde el segundo no hubo
# falsas alarmas.
REVISAR_RUEDA_PCT = 0.07
UMBRAL_RUEDA_PCT = 0.12
UMBRAL_RELOJ_S = 0.05
UMBRAL_RESPUESTA_S = 0.05
COBERTURA_MINIMA = 0.95


def detectar(resultado: dict, ruedas_previas: Sequence[dict] = ()) -> list[dict]:
    """Avisos de un viaje.

    `ruedas_previas` son las desviaciones de los viajes anteriores en que se
    pudieron medir, del más reciente al más antiguo.
    """
    avisos = []

    def avisar(tipo, valor, umbral, **detalle):
        avisos.append({"tipo": tipo, "valor": round(valor, 4), "umbral": umbral, **detalle})

    ruedas = resultado["ruedas_desvio_pct"]
    if ruedas:
        ultimas = [ruedas, *ruedas_previas][:VIAJES_RUEDA]
        if len(ultimas) == VIAJES_RUEDA:
            medianas = {r: median(viaje[r] for viaje in ultimas) for r in ruedas}
            # Solo la peor: al girar una más rápido que la media, las otras parecen lentas.
            peor = max(medianas, key=medianas.get)
            if medianas[peor] > UMBRAL_RUEDA_PCT:
                avisar("rueda_baja", medianas[peor], UMBRAL_RUEDA_PCT, rueda=peor)
            elif medianas[peor] > REVISAR_RUEDA_PCT:
                avisar("revisar_rueda", medianas[peor], REVISAR_RUEDA_PCT, rueda=peor)

    reloj = resultado["reloj"]
    if reloj and abs(reloj["desfase_medio_s"]) > UMBRAL_RELOJ_S:
        avisar("reloj_desajustado", reloj["desfase_medio_s"], UMBRAL_RELOJ_S)
    respuesta = resultado["retraso_respuesta_s"]
    if respuesta is not None and abs(respuesta) > UMBRAL_RESPUESTA_S:
        avisar("respuesta_anomala", respuesta, UMBRAL_RESPUESTA_S)
    if resultado["cobertura"] < COBERTURA_MINIMA:
        avisar("datos_perdidos", resultado["cobertura"], COBERTURA_MINIMA)
    for senal in resultado["senales_ausentes"]:
        avisos.append({"tipo": "senal_ausente", "senal": senal})
    return avisos
