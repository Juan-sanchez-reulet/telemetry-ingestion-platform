import pytest

from gemelo.alinear import comparar
from gemelo.anomalias import detectar
from gemelo.reproducir import gemelo, ventanas
from shared.telemetry_event import SourceType
from tests.viaje import COCHE, INICIO, como_api, conducir

SANO = {"reloj": {"desfase_medio_s": 0.001}, "cobertura": 1.0, "retraso_respuesta_s": 0.01,
        "senales_ausentes": [], "ruedas_desvio_pct": {"fl": 0.02, "fr": -0.01, "rl": 0.0, "rr": -0.01}}
BAJA = {"fl": -0.08, "fr": -0.07, "rl": 0.25, "rr": -0.1}


def _tipos(resultado, previas=()):
    return [a["tipo"] for a in detectar(resultado, previas)]


def test_un_viaje_sano_no_avisa():
    assert _tipos(SANO, [SANO["ruedas_desvio_pct"]] * 2) == []


def test_la_rueda_baja_necesita_tres_viajes():
    r = {**SANO, "ruedas_desvio_pct": BAJA}
    assert _tipos(r) == _tipos(r, [BAJA]) == []
    aviso, = detectar(r, [BAJA, BAJA])
    assert (aviso["tipo"], aviso["rueda"]) == ("rueda_baja", "rl")


def test_una_desviacion_dudosa_pide_revisar():
    dudosa = {"fl": 0.09, "fr": -0.03, "rl": -0.03, "rr": -0.03}
    aviso, = detectar({**SANO, "ruedas_desvio_pct": dudosa}, [dudosa, dudosa])
    assert (aviso["tipo"], aviso["rueda"]) == ("revisar_rueda", "fl")


def test_un_solo_viaje_raro_no_avisa_ni_apaga_el_aviso():
    sana = SANO["ruedas_desvio_pct"]
    assert _tipos({**SANO, "ruedas_desvio_pct": BAJA}, [sana, sana]) == []
    assert _tipos(SANO, [BAJA, BAJA]) == ["rueda_baja"]


@pytest.mark.parametrize("cambio, tipo", [
    ({"reloj": {"desfase_medio_s": -0.2}}, "reloj_desajustado"),
    ({"retraso_respuesta_s": 0.1}, "respuesta_anomala"),
    ({"cobertura": 0.8}, "datos_perdidos"),
    ({"senales_ausentes": ["yaw_rate_dps"]}, "senal_ausente"),
])
def test_cada_problema_tiene_su_aviso(cambio, tipo):
    assert _tipos({**SANO, **cambio}) == [tipo]


def test_lo_que_no_se_pudo_medir_no_es_un_aviso():
    assert _tipos({**SANO, "reloj": None, "retraso_respuesta_s": None, "ruedas_desvio_pct": None}) == []


def test_comparar_mide_la_rueda_baja_en_recta():
    senales = conducir(volante_minimo=1.0)
    simulados = como_api(ventanas(gemelo(senales, COCHE), "v", "c-sim", SourceType.SIMULATED, INICIO))
    senales["wheel_fr_kmh"] = senales["wheel_fr_kmh"] * 1.004
    reales = como_api(ventanas(senales, "v", "c", SourceType.REPLAY, INICIO))
    r = comparar(reales, simulados, INICIO)
    assert max(r["ruedas_desvio_pct"], key=r["ruedas_desvio_pct"].get) == "fr"
    assert len(r["traza"]["t"]) == len(r["traza"]["real"]) == 800
