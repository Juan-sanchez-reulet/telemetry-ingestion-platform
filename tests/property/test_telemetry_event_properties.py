from hypothesis import given, strategies as st
from uuid import uuid4
from shared.telemetry_event import TelemetryEvent, SignalType, SourceType


@given(
    # Excluye strings que son puro whitespace (ej. "\r"): TelemetryEvent los
    # rechaza a propósito (device_id_no_vacio hace .strip()), así que no son
    # un device_id válido cuyo roundtrip debamos probar aquí.
    device_id=st.text(min_size=1, max_size=50).filter(lambda s: s.strip()),
    sequence_number=st.integers(min_value=1, max_value=1_000_000),
    timestamp=st.floats(min_value=1, max_value=2_000_000_000, allow_nan=False, allow_infinity=False),
    lat=st.floats(min_value=-90, max_value=90, allow_nan=False),
    lon=st.floats(min_value=-180, max_value=180, allow_nan=False),
)
def test_telemetry_event_sobrevive_roundtrip_json(device_id, sequence_number, timestamp, lat, lon):
    evento = TelemetryEvent(
        event_id=uuid4(),
        device_id=device_id,
        sequence_number=sequence_number,
        timestamp=timestamp,
        signal_type=SignalType.GPS,
        source_type=SourceType.SIMULATED,
        payload={"lat": lat, "lon": lon},
    )

    json_str = evento.model_dump_json()
    reconstruido = TelemetryEvent.model_validate_json(json_str)

    assert reconstruido == evento

