import os
import time
from uuid import uuid4

# Antes de importar backend: topics y grupo propios, para no mezclarse con un
# consumidor que esté en marcha en la misma máquina.
os.environ["KAFKA_TOPIC"] = "test.telemetry.events"
os.environ["KAFKA_GROUP"] = f"test-{uuid4()}"

import pytest
from confluent_kafka import Consumer, TopicPartition

from backend import broker
from backend.admin import dar_de_alta
from backend.consumidor import Consumidor
from backend.db.session import get_admin_connection

DEVICE_ID_PRUEBA = "rover-01"
API_KEY_PRUEBA = "clave-secreta-123"


def admin(sql, *args):
    conn = get_admin_connection()
    with conn, conn.cursor() as cursor:
        cursor.execute(sql, args)
        filas = cursor.fetchall() if cursor.description else None
    conn.close()
    return filas


def mensajes_de(topic, desde=0):
    """Todos los mensajes de un topic de una partición, sin grupo ni commits."""
    consumer = Consumer({"bootstrap.servers": broker.SERVIDORES, "group.id": f"lector-{uuid4()}"})
    tp = TopicPartition(topic, 0, desde)
    _, fin = consumer.get_watermark_offsets(tp, timeout=5)
    consumer.assign([tp])
    mensajes = consumer.consume(fin - desde, timeout=10) if fin > desde else []
    consumer.close()
    return mensajes


@pytest.fixture(scope="session", autouse=True)
def dispositivo_de_prueba():
    """Garantiza que exista un device autenticable para los tests de integración."""
    dar_de_alta("alta-dispositivo", DEVICE_ID_PRUEBA, API_KEY_PRUEBA)


@pytest.fixture(scope="session")
def consumidor(dispositivo_de_prueba):
    broker.crear_topics()
    consumidor = Consumidor()
    yield consumidor
    consumidor._consumer.close()


@pytest.fixture
def drenar(consumidor):
    """Procesa todo lo publicado hasta ahora, como haría el proceso consumidor."""
    # Otra conexión: en la del consumidor, cada consulta esperaría detrás de una lectura.
    lector = Consumer({"bootstrap.servers": broker.SERVIDORES, "group.id": broker.GRUPO})

    def pendientes():
        tps = [TopicPartition(broker.TOPIC_EVENTOS, p) for p in range(broker.PARTICIONES)]
        tps.append(TopicPartition(broker.TOPIC_AUDITORIA, 0))
        return sum(
            lector.get_watermark_offsets(tp, timeout=5, cached=False)[1] - max(tp.offset, 0)
            for tp in lector.committed(tps, timeout=5)
        )

    def _drenar():
        broker.publicador._obtener().flush(5)
        limite = time.monotonic() + 30
        while pendientes():
            assert time.monotonic() < limite, "el consumidor no avanza"
            consumidor.procesar_lote()

    yield _drenar
    lector.close()


@pytest.fixture
def base_limpia(drenar):
    drenar()
    admin("TRUNCATE TABLE events, event_ids, audit_log")
