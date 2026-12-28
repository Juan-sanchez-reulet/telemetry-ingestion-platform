import os
import pytest
from uuid import uuid4
import sqlite3
import time

from edge.queue.local_queue import LocalQueue
from shared.telemetry_event import TelemetryEvent, SignalType, SourceType


@pytest.fixture
def cola(tmp_path):
    db_path = tmp_path / "test_queue.db"
    return LocalQueue(db_path=str(db_path))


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


def test_enqueue_rechaza_duplicado(cola):
    evento = _evento_valido()
    cola.enqueue(evento)
    with pytest.raises(Exception):
        cola.enqueue(evento)


def test_get_pending_respeta_orden_fifo(cola):
    e1 = _evento_valido(sequence_number=1)
    e2 = _evento_valido(sequence_number=2)
    cola.enqueue(e1)
    cola.enqueue(e2)

    pendientes = cola.get_pending(limit=10)
    assert pendientes[0].evento.event_id == e1.event_id
    assert pendientes[1].evento.event_id == e2.event_id


def test_get_pending_respeta_limit(cola):
    for i in range(1, 6):
        cola.enqueue(_evento_valido(sequence_number=i))

    pendientes = cola.get_pending(limit=3)
    assert len(pendientes) == 3


def test_mark_synced_saca_de_pendientes(cola):
    evento = _evento_valido()
    cola.enqueue(evento)

    cola.mark_synced(evento.event_id)

    pendientes = cola.get_pending(limit=10)
    assert len(pendientes) == 0


def test_mark_synced_evento_inexistente_lanza_error(cola):
    with pytest.raises(ValueError):
        cola.mark_synced(uuid4())


def test_mark_failed_saca_de_pendientes(cola):
    evento = _evento_valido()
    cola.enqueue(evento)

    cola.mark_failed(evento.event_id, "timeout de red")

    pendientes = cola.get_pending(limit=10)
    assert len(pendientes) == 0


def test_mark_failed_evento_inexistente_lanza_error(cola):
    with pytest.raises(ValueError):
        cola.mark_failed(uuid4(), "no existe")
def test_evento_failed_reciente_no_aparece_en_pending(cola):
    evento = _evento_valido()
    cola.enqueue(evento)
    cola.mark_failed(evento.event_id, "timeout simulado")

    # retry_count=1 → backoff de 2s. Recién fallado, no le toca todavía.
    pendientes = cola.get_pending(limit=10)
    assert len(pendientes) == 0


def test_evento_failed_con_backoff_cumplido_si_aparece(cola):
    evento = _evento_valido()
    cola.enqueue(evento)
    cola.mark_failed(evento.event_id, "timeout simulado")

    # Retrocedemos manualmente last_attempt_at para simular que ya pasó tiempo,
    # sin tener que dormir de verdad en el test.
    conn = sqlite3.connect(cola.db_path)
    tiempo_pasado = time.time() - 10  # hace 10 segundos, backoff de 2s ya cumplido
    conn.execute(
        "UPDATE events SET last_attempt_at = ? WHERE event_id = ?",
        (tiempo_pasado, str(evento.event_id)),
    )
    conn.commit()
    conn.close()

    pendientes = cola.get_pending(limit=10)
    assert len(pendientes) == 1
    assert pendientes[0].evento.event_id == evento.event_id


def test_backoff_tiene_tope_maximo(cola):
    evento = _evento_valido()
    cola.enqueue(evento)
    cola.mark_failed(evento.event_id, "fallo simulado")

    conn = sqlite3.connect(cola.db_path)
    # retry_count alto (sin tope, 2**20 segundos son ~12 días de espera) pero
    # last_attempt_at apenas un poco más viejo que el tope configurado.
    tiempo_pasado = time.time() - (LocalQueue.MAX_BACKOFF_SECONDS + 10)
    conn.execute(
        "UPDATE events SET retry_count = 20, last_attempt_at = ? WHERE event_id = ?",
        (tiempo_pasado, str(evento.event_id)),
    )
    conn.commit()
    conn.close()

    pendientes = cola.get_pending(limit=10)
    assert len(pendientes) == 1  # el tope evita esperas de días/años


def test_mark_permanently_failed_saca_de_pendientes_para_siempre(cola):
    evento = _evento_valido()
    cola.enqueue(evento)

    cola.mark_permanently_failed(evento.event_id, "API key inválida")

    conn = sqlite3.connect(cola.db_path)
    tiempo_pasado = time.time() - (LocalQueue.MAX_BACKOFF_SECONDS + 10)
    conn.execute(
        "UPDATE events SET last_attempt_at = ? WHERE event_id = ?",
        (tiempo_pasado, str(evento.event_id)),
    )
    conn.commit()
    conn.close()

    # A diferencia de 'failed', ni siquiera con el backoff cumplido reaparece.
    assert cola.get_pending(limit=10) == []


def test_mark_permanently_failed_evento_inexistente_lanza_error(cola):
    with pytest.raises(ValueError):
        cola.mark_permanently_failed(uuid4(), "no existe")


def test_jitter_es_estable_acotado_y_distinto_por_device(cola):
    esperas = [cola._espera(f"rover-{i}", retry_count=5) for i in range(200)]
    assert all(16 <= espera <= 32 for espera in esperas)  # base: 2**5 = 32 s
    assert len(set(esperas)) == 200  # no vuelven todos a la vez
    assert cola._espera("rover-1", 5) == cola._espera("rover-1", 5)  # releer no lo cambia


def test_los_nuevos_no_adelantan_al_que_espera_su_reintento(cola):
    primero, segundo = _evento_valido(sequence_number=1), _evento_valido(sequence_number=2)
    cola.enqueue(primero)
    cola.mark_failed(primero.event_id, "backend respondió 503")
    cola.enqueue(segundo)
    assert cola.get_pending(limit=10) == []

    conn = sqlite3.connect(cola.db_path)
    conn.execute("UPDATE events SET last_attempt_at = 0 WHERE status = 'failed'")
    conn.commit()
    conn.close()
    assert [p.evento.sequence_number for p in cola.get_pending(limit=10)] == [1, 2]


def test_al_actualizar_se_recuperan_los_descartados_por_una_clave_invalida(cola):
    por_clave, por_contenido = _evento_valido(sequence_number=1), _evento_valido(sequence_number=2)
    for evento in (por_clave, por_contenido):
        cola.enqueue(evento)
    # El texto exacto que guardaba la versión anterior.
    cola.mark_permanently_failed(
        por_clave.event_id, "backend respondió 401: fallo no recuperable, requiere intervención")
    cola.mark_permanently_failed(por_contenido.event_id, "evento inválido: campos inválidos: payload")

    reabierta = LocalQueue(db_path=cola.db_path)
    assert [p.evento.event_id for p in reabierta.get_pending(limit=10)] == [por_clave.event_id]
