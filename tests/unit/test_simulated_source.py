from edge.sources.simulated import SimulatedSource


def test_sequence_number_incrementa():
    fuente = SimulatedSource(device_id="rover-01")
    e1 = fuente.read()
    e2 = fuente.read()
    assert e1.sequence_number == 1
    assert e2.sequence_number == 2


def test_event_id_es_unico_por_lectura():
    fuente = SimulatedSource(device_id="rover-01")
    e1 = fuente.read()
    e2 = fuente.read()
    assert e1.event_id != e2.event_id


def test_device_id_consistente():
    fuente = SimulatedSource(device_id="rover-01")
    evento = fuente.read()
    assert evento.device_id == "rover-01"
    