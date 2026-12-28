"""Publicación en Redpanda y vigilancia del atraso del consumidor (ADR 008)."""
import json
import logging
import os
import threading
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)

SERVIDORES = os.getenv("KAFKA_BROKERS", "127.0.0.1:19092")
TOPIC_EVENTOS = os.getenv("KAFKA_TOPIC", "telemetry.events")
TOPIC_AUDITORIA = f"{TOPIC_EVENTOS}.audit"
TOPIC_NO_ADMITIDOS = f"{TOPIC_EVENTOS}.dlq"
GRUPO = os.getenv("KAFKA_GROUP", "atlas-postgres")

# Techo de paralelismo del consumidor. Ampliarlo después cambia qué partición
# corresponde a cada device y rompe su orden mientras convivan ambos repartos.
PARTICIONES = int(os.getenv("KAFKA_PARTITIONS", "12"))
RETENCION_MS = 7 * 24 * 3600 * 1000

# A partir de aquí la API deja de aceptar y el edge guarda los eventos en su
# disco. Debe caber en el de Redpanda: 5 millones de eventos pequeños son ~0,5 GB.
ATRASO_MAXIMO = int(os.getenv("BACKLOG_MAX_EVENTS", "5000000"))


class BrokerNoDisponible(Exception):
    """Redpanda no confirmó a tiempo que los mensajes están en disco."""


class Saturado(Exception):
    """El atraso supera el máximo: aceptar más pondría en riesgo lo ya aceptado."""


def crear_topics() -> None:
    config = {
        "retention.ms": str(RETENCION_MS),
        "retention.bytes": "-1",  # nunca borrar por tamaño: podría no haberse consumido
        "write.caching": "false",  # confirmar solo después de fsync
    }
    admin = AdminClient({"bootstrap.servers": SERVIDORES})
    futuros = admin.create_topics([
        NewTopic(TOPIC_EVENTOS, PARTICIONES, 1, config=config),
        NewTopic(TOPIC_AUDITORIA, 1, 1, config=config),
        NewTopic(TOPIC_NO_ADMITIDOS, 1, 1, config={**config, "retention.ms": "-1"}),
    ])
    for futuro in futuros.values():
        try:
            futuro.result(timeout=15)
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


class Publicador:
    """Productor compartido por todas las peticiones de una instancia."""

    def __init__(self, timeout: float = 5.0):
        self._timeout = timeout
        self._lock = threading.Lock()
        self._productor: Producer | None = None

    def publicar(self, mensajes: list[tuple[str, str | None, dict]]) -> None:
        """Publica (topic, clave, valor) y espera a que todos estén en disco.

        Si falla, algunos pueden haberse guardado igualmente: el reenvío del edge
        los repetirá y el consumidor los reconocerá como duplicados.
        """
        if not mensajes:
            return
        espera = _Entrega(len(mensajes))
        productor = self._obtener()
        try:
            for topic, clave, valor in mensajes:
                productor.produce(topic, key=clave, value=json.dumps(valor), on_delivery=espera)
        except (BufferError, KafkaException) as e:
            raise BrokerNoDisponible(str(e)) from e
        if not espera.terminado.wait(self._timeout + 1):
            raise BrokerNoDisponible("sin confirmación a tiempo")
        if espera.error is not None:
            if espera.error.fatal():
                with self._lock:
                    self._productor = None  # un error fatal inutiliza el productor
            raise BrokerNoDisponible(espera.error.str())

    def publicar_sin_esperar(self, topic: str, clave: str | None, valor: dict) -> None:
        """Para auditar rechazos: si falla, el rechazo sigue siendo válido."""
        try:
            self._obtener().produce(topic, key=clave, value=json.dumps(valor))
        except (BufferError, KafkaException):
            logger.warning("No se pudo publicar en %s", topic)

    def _obtener(self) -> Producer:
        with self._lock:
            if self._productor is None:
                self._productor = Producer({
                    "bootstrap.servers": SERVIDORES,
                    "acks": "all",
                    # Sin esto, un reintento interno podría reordenar o repetir mensajes.
                    "enable.idempotence": True,
                    "message.timeout.ms": int(self._timeout * 1000),
                    "linger.ms": 5,
                    "compression.type": "lz4",
                })
                threading.Thread(target=self._atender, args=(self._productor,), daemon=True).start()
            return self._productor

    def _atender(self, productor: Producer) -> None:
        while self._productor is productor:
            productor.poll(0.1)


class _Entrega:
    """Cuenta las confirmaciones de un grupo de mensajes."""

    def __init__(self, pendientes: int):
        self._pendientes = pendientes
        self.error = None
        self.terminado = threading.Event()

    def __call__(self, error, _mensaje) -> None:  # siempre desde el hilo de _atender
        self.error = self.error or error
        self._pendientes -= 1
        if self._pendientes == 0:
            self.terminado.set()


class Vigilante:
    """Mide cuántos eventos aceptados faltan por llegar a Postgres."""

    def __init__(self, maximo: int = ATRASO_MAXIMO, intervalo: float = 2.0):
        self._maximo = maximo
        self._intervalo = intervalo
        self._consumer: Consumer | None = None
        self._parar = threading.Event()
        self.atraso_por_particion: dict[int, int] = {}
        self.saturado = False

    @property
    def atraso(self) -> int:
        return sum(self.atraso_por_particion.values())

    def medir(self) -> int:
        if self._consumer is None:
            # Solo consulta offsets del grupo: nunca se suscribe ni consume.
            self._consumer = Consumer({"bootstrap.servers": SERVIDORES, "group.id": GRUPO})
        tps = [TopicPartition(TOPIC_EVENTOS, p) for p in range(PARTICIONES)]
        atraso = {}
        for tp in self._consumer.committed(tps, timeout=5):
            primero, ultimo = self._consumer.get_watermark_offsets(tp, timeout=5, cached=False)
            atraso[tp.partition] = ultimo - max(tp.offset, primero)
            if 0 <= tp.offset < primero:
                logger.error("Partición %d: %d eventos caducaron en Redpanda sin consumirse",
                             tp.partition, primero - tp.offset)
        self._actualizar(atraso)
        return self.atraso

    def _actualizar(self, atraso: dict[int, int]) -> None:
        self.atraso_por_particion = atraso
        # Histéresis: sin ella, la API abriría y cerraría cada pocos segundos.
        self.saturado = self.atraso > self._maximo * (0.8 if self.saturado else 1)

    def comprobar(self) -> None:
        if self.saturado:
            raise Saturado()

    def iniciar(self) -> None:
        def bucle():
            while not self._parar.wait(self._intervalo):
                try:
                    self.medir()
                except KafkaException as e:
                    # Sin broker, publicar ya falla por su cuenta: no hace falta cerrar aquí.
                    logger.warning("No se pudo medir el atraso: %s", e)
        self._parar.clear()
        threading.Thread(target=bucle, daemon=True).start()

    def detener(self) -> None:
        self._parar.set()


publicador = Publicador()
vigilante = Vigilante()


def mensaje_auditoria(device_id: str | None, accion: str, resultado: str, detalle: str) -> tuple:
    return TOPIC_AUDITORIA, device_id, {
        "device_id": device_id, "action": accion, "result": resultado,
        # Puede contener texto arbitrario del cliente: sin NUL ni surrogates sueltos,
        # que Postgres no admite.
        "detail": detalle.replace("\x00", "").encode("utf-8", "replace").decode()[:300],
    }
