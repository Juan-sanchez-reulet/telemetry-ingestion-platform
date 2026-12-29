"""Consumidor: pasa los eventos de Redpanda a Postgres.

    python -m backend.consumidor

Se pueden arrancar varios: Redpanda reparte las particiones entre ellos. El
orden de cada paso es la garantía: primero el commit en Postgres, después el
offset. Morir entre ambos repite el lote, y la idempotencia lo absorbe.
"""
import json
import logging
import signal
import time

import psycopg2
from confluent_kafka import Consumer, KafkaException, TopicPartition

from backend import broker
from backend.broker import BrokerNoDisponible, Publicador
from backend.db.session import CONSUMIDOR, PoolConexiones, conectar
from backend.persistencia import ACCION, ERRORES_DE_DATOS, Registro, guardar_lote, registrar_auditoria
from backend.salud import Latido

logger = logging.getLogger(__name__)

TAMANO_LOTE = 2000
ESPERA_MAXIMA = 5.0


class Consumidor:
    def __init__(self, pool: PoolConexiones | None = None, espera_lote: float = 0.1):
        self._pool = pool or PoolConexiones(abrir=lambda: conectar(CONSUMIDOR), size=1)
        self._publicador = Publicador()
        self._espera_lote = espera_lote
        self._activo = True
        self._consumer = Consumer({
            "bootstrap.servers": broker.SERVIDORES,
            "group.id": broker.GRUPO,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            # Al entrar o salir un consumidor solo se mueven las particiones necesarias.
            "partition.assignment.strategy": "cooperative-sticky",
        })
        self._consumer.subscribe([broker.TOPIC_EVENTOS, broker.TOPIC_AUDITORIA])

    def parar(self, *_):
        self._activo = False

    def ejecutar(self) -> None:
        try:
            while self._activo:
                self.procesar_lote()
        finally:
            self._consumer.close()

    def procesar_lote(self) -> int:
        """Procesa un lote completo. Devuelve cuántos mensajes tenía."""
        mensajes = []
        for mensaje in self._consumer.consume(TAMANO_LOTE, timeout=self._espera_lote):
            if mensaje.error():
                logger.warning("Error de Redpanda: %s", mensaje.error())
            else:
                mensajes.append(mensaje)
        if not mensajes:
            return 0

        # El lote no se suelta hasta guardarlo: saltárselo perdería eventos que el
        # edge ya borró. Si se tarda demasiado, Redpanda lo asigna a otro
        # consumidor, que lo repetirá sin duplicar nada.
        espera = 0.5
        while True:
            try:
                self._guardar(mensajes)
                break
            except (psycopg2.OperationalError, psycopg2.InterfaceError, BrokerNoDisponible) as e:
                if not self._activo:
                    return 0  # sin confirmar el offset: otro consumidor lo repetirá
                logger.warning("Lote de %d pendiente (%s); reintento en %.1f s",
                               len(mensajes), type(e).__name__, espera)
                time.sleep(espera)
                espera = min(espera * 2, ESPERA_MAXIMA)

        try:
            self._consumer.commit(offsets=_siguientes_offsets(mensajes), asynchronous=False)
        except KafkaException as e:
            logger.warning("Offset sin confirmar, el lote puede repetirse: %s", e)
        return len(mensajes)

    def _guardar(self, mensajes: list) -> None:
        registros, auditoria, no_admitidos = [], [], []
        for mensaje in mensajes:
            try:
                if mensaje.topic() == broker.TOPIC_AUDITORIA:
                    fila = json.loads(mensaje.value())
                    auditoria.append((fila["device_id"], fila["action"], fila["result"], fila["detail"]))
                else:
                    registros.append(Registro.desde_mensaje(mensaje.value()))
            except ERRORES_DE_DATOS:
                no_admitidos.append((None, mensaje.value(), "mensaje ilegible"))

        with self._pool.conexion() as conn:
            _, rechazados = guardar_lote(conn, registros)
            no_admitidos += [
                (r.evento.get("device_id"), json.dumps(r.evento).encode(), motivo) for r, motivo in rechazados
            ]
            with conn.cursor() as cursor:
                cursor.execute("SAVEPOINT auditoria")
                try:
                    registrar_auditoria(cursor, auditoria)
                except ERRORES_DE_DATOS:
                    # Una fila corrupta no puede bloquear la partición para siempre.
                    cursor.execute("ROLLBACK TO SAVEPOINT auditoria")
                    no_admitidos += [(None, json.dumps(f).encode(), "auditoría ilegible") for f in auditoria]
                registrar_auditoria(cursor, [
                    (device_id, ACCION, "rejected", f"{motivo}: ver {broker.TOPIC_NO_ADMITIDOS}")
                    for device_id, _, motivo in no_admitidos
                ])
            # El edge ya no tiene estos eventos: se apartan enteros, no se tiran.
            # Antes del commit, para que un fallo aquí repita el lote.
            self._publicador.publicar([
                (broker.TOPIC_NO_ADMITIDOS, device_id, {
                    "motivo": motivo, "contenido": contenido.decode("utf-8", "replace"), "at": time.time(),
                }) for device_id, contenido, motivo in no_admitidos
            ])


def _siguientes_offsets(mensajes: list) -> list:
    ultimos = {}
    for m in mensajes:
        clave = (m.topic(), m.partition())
        ultimos[clave] = max(ultimos.get(clave, -1), m.offset())
    return [TopicPartition(topic, particion, offset + 1) for (topic, particion), offset in ultimos.items()]


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    consumidor = Consumidor()
    signal.signal(signal.SIGTERM, consumidor.parar)
    signal.signal(signal.SIGINT, consumidor.parar)
    logger.info("Consumiendo %s", broker.TOPIC_EVENTOS)
    latido = Latido("consumidor", CONSUMIDOR).iniciar()
    try:
        consumidor.ejecutar()
    finally:
        latido.detener()


if __name__ == "__main__":
    main()
