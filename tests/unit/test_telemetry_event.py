import pytest
from uuid import uuid4
from pydantic import ValidationError
from shared.telemetry_event import TelemetryEvent, SignalType, SourceType


def _evento_valido(**overrides):
    base = dict(
        event_id=uuid4(),
        device_id="rover-01",
        sequence_number=1,
        timestamp=1720000000.0,
        signal_type=SignalType.GPS,
        source_type=SourceType.SIMULATED,
        payload={"lat": 40.4, "lon": -3.7},
    )
    base.update(overrides)
    return TelemetryEvent(**base)


def test_crea_evento_valido():
    evento = _evento_valido()
    assert evento.sequence_number == 1
    assert evento.schema_version == 1


def test_serializa_y_reconstruye_sin_perdida():
    evento = _evento_valido()
    json_str = evento.model_dump_json()
    reconstruido = TelemetryEvent.model_validate_json(json_str)
    assert reconstruido == evento


def test_rechaza_sequence_negativo():
    with pytest.raises(ValidationError):
        _evento_valido(sequence_number=-1)


def test_rechaza_payload_vacio():
    with pytest.raises(ValidationError):
        _evento_valido(payload={})


def test_rechaza_signal_type_invalido():
    with pytest.raises(ValidationError):
        _evento_valido(signal_type="no_existe")