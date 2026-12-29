from dataclasses import replace
from datetime import datetime, timezone

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from gemelo import dataset
from gemelo.alinear import comparar
from gemelo.dataset import DT
from gemelo.reproducir import encolar, gemelo, ventanas
from gemelo.simulador import RUEDAS, ajustar
from edge.queue.local_queue import LocalQueue
from shared.telemetry_event import MAX_MUESTRAS, SignalType, SourceType, TelemetryEvent
from tests.viaje import COCHE, INICIO, como_api, conducir


def _par(senales, coche=COCHE, **reloj):
    reales = como_api(ventanas(senales, "viaje", "coche", SourceType.REPLAY, INICIO, **reloj))
    simulados = como_api(ventanas(gemelo(senales, coche), "viaje", "coche-sim", SourceType.SIMULATED, INICIO))
    return reales, simulados


# --- Contrato de la ventana ---

def _evento(payload):
    return TelemetryEvent(event_id="00000000-0000-0000-0000-000000000001", device_id="coche", sequence_number=1,
                          timestamp=INICIO, signal_type=SignalType.VEHICLE_DYNAMICS, source_type=SourceType.REPLAY,
                          payload=payload)


@pytest.mark.parametrize("payload", [
    {"dt": 0.01},
    {"dt": 0, "signals": {"a": [1]}},
    {"dt": True, "signals": {"a": [1]}},
    {"dt": 0.01, "signals": {}},
    {"dt": 0.01, "signals": {"a": []}},
    {"dt": 0.01, "signals": {"a": [1, 2], "b": [1]}},
    {"dt": 0.01, "signals": {"a": [1, None]}},
    {"dt": 0.01, "signals": {"a": ["1"]}},
    {"dt": 0.01, "signals": {"a": [float("nan")]}},
    {"dt": 0.01, "signals": {"a": [0.0] * (MAX_MUESTRAS + 1)}},
])
def test_rechaza_ventanas_mal_formadas(payload):
    with pytest.raises(ValidationError):
        _evento(payload)


def test_una_senal_ausente_se_omite_y_se_acepta():
    assert _evento({"dt": 0.01, "signals": {"steering_deg": [1.0, 2.0]}})


# --- Dataset ---

def test_lee_columnas_por_nombre_y_convierte_texto(tmp_path):
    """El coche C: otro orden, sin velocidad de giro, y números guardados como texto."""
    ruta = tmp_path / "c.parquet"
    pq.write_table(pa.table({"Time [s]": [0.01, 0.02], "Steering angle of first axle [s]": ["1.5", "-2"],
                             "Wheel speed (Rear Left) [km/h]": ["30.1", "30.2"]}), ruta)
    senales = dataset.leer(ruta)
    assert set(senales) == {"steering_deg", "wheel_rl_kmh"}
    assert senales["steering_deg"].tolist() == [1.5, -2.0]


def test_no_acepta_un_muestreo_irregular(tmp_path):
    ruta = tmp_path / "hueco.parquet"
    pq.write_table(pa.table({"Time [s]": [0.01, 0.02, 0.05], "Yaw rate [deg/s]": ["1", "1", "1"]}), ruta)
    with pytest.raises(ValueError, match="uniforme"):
        dataset.leer(ruta)


# --- Reproducción ---

def test_repetir_la_misma_reproduccion_genera_los_mismos_eventos(tmp_path):
    senales = conducir(10)
    primera, segunda = (list(ventanas(senales, "v", "coche", SourceType.REPLAY, INICIO)) for _ in range(2))
    otra = list(ventanas(senales, "v", "coche", SourceType.REPLAY, INICIO + 60))
    assert primera == segunda
    assert not {e.event_id for e in primera} & {e.event_id for e in otra}

    cola = LocalQueue(str(tmp_path / "cola.db"))
    encolar(cola, primera)
    encolar(cola, segunda)  # p. ej. tras una caída a mitad
    assert cola.contar_pendientes() == 10


def test_la_ultima_ventana_puede_ser_mas_corta():
    eventos = list(ventanas(conducir(2.5), "v", "coche", SourceType.REPLAY, INICIO))
    assert [len(e.payload["signals"]["steering_deg"]) for e in eventos] == [100, 100, 50]


# --- Simulador ---

def test_ajustar_recupera_los_parametros_del_coche():
    p = ajustar([conducir(semilla=s) for s in range(3)])
    assert p.batalla == pytest.approx(COCHE.batalla, rel=0.02)
    assert p.via == pytest.approx(COCHE.via, rel=0.02)
    assert (p.retraso + p.inercia * 100) == pytest.approx(COCHE.retraso + COCHE.inercia * 100, abs=1.5)
    assert p.ruedas == pytest.approx(COCHE.ruedas, abs=3e-4)


def test_el_simulador_no_ve_la_rueda_baja():
    """La media de las cuatro diluye la rueda anómala, pero no la esconde."""
    senales = conducir()
    senales["wheel_rl_kmh"] = senales["wheel_rl_kmh"] * 1.004
    previsto = gemelo(senales, COCHE)
    desvio = {r: np.median(senales[r] / previsto[r] - 1) * 100 for r in RUEDAS}
    assert max(desvio, key=desvio.get) == "wheel_rl_kmh"
    assert desvio["wheel_rl_kmh"] == pytest.approx(0.3, abs=0.03)


# --- Alineación ---

@pytest.mark.parametrize("desfase, deriva", [(0, 0), (0.05, 0), (-0.7, 300e-6), (1.5, -500e-6)])
def test_mide_el_error_del_reloj_y_lo_corrige(desfase, deriva):
    r = comparar(*_par(conducir(), desfase=desfase, deriva=deriva), INICIO)
    # A mitad del viaje, que es donde la estimación tiene más apoyo.
    assert r["reloj"]["desfase_s"] + 40 * r["reloj"]["deriva"] == pytest.approx(desfase + 40 * deriva, abs=0.003)
    assert r["reloj"]["deriva"] == pytest.approx(deriva, abs=100e-6)
    assert r["diferencias"]["yaw_rate_dps"]["rmse"] < 0.2


def test_un_coche_que_tarda_mas_en_girar_no_se_toma_por_un_reloj_atrasado():
    lento = conducir(coche=replace(COCHE, retraso=COCHE.retraso + 10))
    r = comparar(*_par(lento, desfase=0.2), INICIO)
    assert r["reloj"]["desfase_s"] == pytest.approx(0.2, abs=0.003)
    assert r["retraso_respuesta_s"] == pytest.approx(0.1, abs=0.01)
    assert r["diferencias"]["yaw_rate_dps"]["rmse"] > 0.3


def test_en_linea_recta_no_inventa_un_desfase():
    r = comparar(*_par(conducir(volante_minimo=0.05), desfase=0.5), INICIO)
    assert r["reloj"] is None


def test_los_huecos_no_se_rellenan():
    reales, simulados = _par(conducir(), desfase=0.05)
    r = comparar([e for i, e in enumerate(reales) if i % 8 != 3], simulados, INICIO)
    assert r["cobertura"] == pytest.approx(70 / 80, abs=0.01)
    assert r["reloj"]["desfase_s"] == pytest.approx(0.05, abs=0.003)
    assert r["diferencias"]["yaw_rate_dps"]["rmse"] < 0.2


def test_orden_y_duplicados_no_cambian_el_resultado():
    reales, simulados = _par(conducir(30))
    assert comparar(reales[::-1] + reales[:5], simulados, INICIO) == comparar(reales, simulados, INICIO)


def test_dice_que_senales_no_ha_podido_comparar():
    senales = conducir(30)
    simulados = _par(senales)[1]
    del senales["yaw_rate_dps"]
    reales = como_api(ventanas(senales, "viaje", "coche", SourceType.REPLAY, INICIO))
    r = comparar(reales, simulados, INICIO)
    assert r["senales_ausentes"] == ["yaw_rate_dps"]
    assert r["retraso_respuesta_s"] is None


def test_sin_datos_de_un_lado_la_cobertura_es_cero():
    reales, _ = _par(conducir(10))
    r = comparar(reales, [], INICIO)
    assert (r["cobertura"], r["reloj"], r["diferencias"]) == (0.0, None, {})


@pytest.mark.parametrize("cada_real, cada_simulado", [(2, 1), (1, 2), (5, 1), (1, 5)])
def test_compara_fuentes_que_miden_a_distinta_frecuencia(cada_real, cada_simulado):
    """100, 50 y 20 Hz: ni inventa huecos ni confunde ir más lento con perder datos."""
    senales = conducir()
    simulada = gemelo(senales, COCHE)

    def a_ritmo(todas, cada, fuente, **reloj):
        eventos = como_api(ventanas({s: v[::cada] for s, v in todas.items()}, "v", "c", fuente, INICIO, **reloj))
        for n, e in enumerate(eventos):
            e["payload"]["dt"] = DT * cada
            e["timestamp"] = datetime.fromtimestamp(INICIO + reloj.get("desfase", 0) + n * cada, timezone.utc).isoformat()
        return eventos

    r = comparar(a_ritmo(senales, cada_real, SourceType.REPLAY, desfase=0.12),
                 a_ritmo(simulada, cada_simulado, SourceType.SIMULATED), INICIO)
    assert r["cobertura"] > 0.99
    assert r["reloj"]["desfase_medio_s"] == pytest.approx(0.12, abs=0.01)
    assert r["diferencias"]["yaw_rate_dps"]["rmse"] < 0.1
    assert len(r["traza"]["t"]) == pytest.approx(len(senales["steering_deg"]) / 10, rel=0.01)
