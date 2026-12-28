import logging
import random
import time
from typing import Callable

import requests

logger = logging.getLogger(__name__)

# El batch entero está mal formado según el contrato: fallará igual la próxima
# vez. 429 y 5xx no están aquí a propósito: son transitorios.
CODIGOS_FALLO_PERMANENTE = {422}

# El problema es la credencial, no los eventos: se conservan intactos.
CODIGOS_CREDENCIAL = {401, 403}

ENVIADOS = ("accepted", "synced", "duplicate")


class SyncWorker:
    """Envía la cola local al backend.

    `api_key` puede ser una función, para leer la clave vigente de donde se
    guarde (un fichero, un gestor de secretos) sin reiniciar el proceso.

    Antes de enviar con una clave nueva comprueba de quién es. Si es inválida, o
    es de otro dispositivo, pausa los envíos y vuelve a comprobarlo cada cierto
    tiempo; mientras tanto los eventos siguen pendientes, con los mismos
    identificadores.
    """

    PAUSA_INICIAL = 5.0
    PAUSA_MAXIMA = 300.0

    def __init__(self, queue, backend_url: str, api_key: str | Callable[[], str], batch_size: int = 50):
        self.queue = queue
        self.backend_url = backend_url
        self.api_key = api_key
        self.batch_size = batch_size
        self.motivo_pausa: str | None = None
        self._clave_aplazada: str | None = None
        self._clave_verificada: str | None = None
        self._pausa = self.PAUSA_INICIAL
        self._reintentar_en = 0.0

    def _clave(self) -> str:
        return self.api_key() if callable(self.api_key) else self.api_key

    def _pausar(self, clave: str, motivo: str) -> None:
        if self.motivo_pausa != motivo:
            logger.error("Envíos en pausa: %s. Los eventos se conservan.", motivo)
        self.motivo_pausa = motivo
        self._clave_verificada = None
        self._aplazar(clave)

    def _aplazar(self, clave: str) -> None:
        self._clave_aplazada = clave
        self._reintentar_en = time.monotonic() + self._pausa * random.uniform(0.5, 1)
        self._pausa = min(self._pausa * 2, self.PAUSA_MAXIMA)

    def _credencial_valida(self, clave: str, device_id: str) -> bool:
        """Comprueba, una vez por clave, que pertenece a `device_id`."""
        if clave == self._clave_verificada:
            return True
        # Una clave nueva se prueba ya, sin agotar la espera de la anterior.
        if clave == self._clave_aplazada and time.monotonic() < self._reintentar_en:
            return False
        try:
            r = requests.get(f"{self.backend_url}/identity", headers={"X-Api-Key": clave}, timeout=10)
        except requests.exceptions.RequestException:
            self._aplazar(clave)  # sin red no se sabe si la clave es válida
            return False
        if r.status_code in CODIGOS_CREDENCIAL:
            self._pausar(clave, "API key inválida")
            return False
        if r.status_code != 200:
            self._aplazar(clave)
            return False
        identidad = r.json()
        if (identidad["role"], identidad["id"]) != ("dispositivo", device_id):
            self._pausar(clave, f"la API key es de {identidad['id']}, no de {device_id}")
            return False
        if self.motivo_pausa:
            logger.info("Credencial corregida: se reanudan los envíos")
        self.motivo_pausa = self._clave_aplazada = None
        self._pausa = self.PAUSA_INICIAL
        self._clave_verificada = clave
        return True

    def _construir_payload(self, pendientes: list) -> dict:
        eventos_json = []
        for p in pendientes:
            datos = p.evento.model_dump(mode="json")
            datos["retry_count_al_llegar"] = p.retry_count
            eventos_json.append(datos)
        return {"events": eventos_json}

    def _enviar_batch(self, payload: dict, clave: str) -> requests.Response:
        return requests.post(
            f"{self.backend_url}/events/batch",
            json=payload,
            headers={"X-Api-Key": clave},
            timeout=10,
        )

    def _procesar_respuesta(self, response) -> None:
        data = response.json()
        for resultado in data["results"]:
            event_id = resultado["event_id"]
            if resultado["status"] in ENVIADOS:
                self.queue.mark_synced(event_id)
            else:
                # `rejected` significa que el contenido del evento es inválido:
                # reenviarlo igual fallaría igual. Se conserva en SQLite con su
                # motivo, pero no se reintenta. Los fallos transitorios del
                # backend llegan como 503, nunca como `rejected`.
                self.queue.mark_permanently_failed(event_id, resultado.get("error", "rechazado por backend"))

    def sync_once(self) -> None:
        eventos = self.queue.get_pending(limit=self.batch_size)
        if not eventos:
            return

        clave = self._clave()
        if not self._credencial_valida(clave, eventos[0].evento.device_id):
            return

        payload = self._construir_payload(eventos)

        try:
            response = self._enviar_batch(payload, clave)
        except requests.exceptions.RequestException as e:
            for pendiente in eventos:
                self.queue.mark_failed(pendiente.evento.event_id, f"error de red: {e}")
            return

        if response.status_code in (200, 202):
            self._procesar_respuesta(response)
        elif response.status_code in CODIGOS_CREDENCIAL:
            self._pausar(clave, "API key inválida")  # revocada desde la última comprobación
        elif response.status_code in CODIGOS_FALLO_PERMANENTE:
            for pendiente in eventos:
                self.queue.mark_permanently_failed(
                    pendiente.evento.event_id,
                    f"backend respondió {response.status_code}: fallo no recuperable, requiere intervención",
                )
        else:
            for pendiente in eventos:
                self.queue.mark_failed(pendiente.evento.event_id, f"backend respondió {response.status_code}")
