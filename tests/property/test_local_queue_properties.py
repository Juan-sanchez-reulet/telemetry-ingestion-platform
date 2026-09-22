import tempfile
import os
from hypothesis import given, strategies as st, settings
from uuid import uuid4
import pytest

from edge.queue.local_queue import LocalQueue
from shared.telemetry_event import TelemetryEvent, SignalType, SourceType


@given(
    # Excluye strings de puro whitespace (ej. "\r"): TelemetryEvent los
    # rechaza a propósito (device_id_no_vacio hace .strip()).
    device_id=st.text(min_size=1, max_size=50).filter(lambda s: s.strip()),
    sequence_number=st.integers(min_value=1, max_value=1_000_000),
    lat=st.floats(min_value=-90, max_value=90, allow_nan=False),
    lon=st.floats(min_value=-180, max_value=180, allow_nan=False),
)
@settings(max_examples=50)
def test_enqueue_es_idempotente_para_cualquier_evento(device_id, sequence_number, lat, lon):
    db_path = os.path.join(tempfile.gettempdir(), f"idempotencia_{uuid4()}.db")
    cola = LocalQueue(db_path=db_path)

    evento = TelemetryEvent(
        event_id=uuid4(),
        device_id=device_id,
        sequence_number=sequence_number,
        timestamp=1720000000.0,
        signal_type=SignalType.GPS,
        source_type=SourceType.SIMULATED,
        payload={"lat": lat, "lon": lon},
    )

    cola.enqueue(evento)

    with pytest.raises(Exception):
        cola.enqueue(evento)

    pendientes = cola.get_pending(limit=10)
    assert len(pendientes) == 1

    os.remove(db_path)  # limpieza manual, ya que no usamos tmp_path