import requests
import time

# Códigos de respuesta que ningún reintento va a resolver por sí solo:
# 401/403 (credencial inválida) y 422 (el batch entero está mal formado según
# el contrato) fallarán exactamente igual la próxima vez con los mismos datos.
# 429 y 5xx sí se excluyen a propósito: son transitorios (rate limit,
# backend caído) y sí deben seguir reintentándose con backoff.
CODIGOS_FALLO_PERMANENTE = {401, 403, 422}


class SyncWorker:
    def __init__(self, queue, backend_url: str, api_key: str, batch_size: int = 50):
        self.queue = queue
        self.backend_url = backend_url
        self.api_key = api_key
        self.batch_size = batch_size

    def _construir_payload(self, pendientes: list) -> dict:
        eventos_json = []
        for p in pendientes:
            datos = p.evento.model_dump(mode="json")
            datos["retry_count_al_llegar"] = p.retry_count
            eventos_json.append(datos)
        return {"events": eventos_json}
    def _enviar_batch(self, payload: dict) -> requests.Response:
        return requests.post(
            f"{self.backend_url}/events/batch",
            json=payload,
            headers={"X-Api-Key": self.api_key},
            timeout=10,
        )

    def _procesar_respuesta(self, response) -> None:
        data = response.json()
        for resultado in data["results"]:
            event_id = resultado["event_id"]
            if resultado["status"] in ("synced", "duplicate"):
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

        payload = self._construir_payload(eventos)

        try:
            response = self._enviar_batch(payload)
        except requests.exceptions.RequestException as e:
            for pendiente in eventos:
                self.queue.mark_failed(pendiente.evento.event_id, f"error de red: {e}")
            return

        if response.status_code == 200:
            self._procesar_respuesta(response)
        elif response.status_code in CODIGOS_FALLO_PERMANENTE:
            for pendiente in eventos:
                self.queue.mark_permanently_failed(
                    pendiente.evento.event_id,
                    f"backend respondió {response.status_code}: fallo no recuperable, requiere intervención",
                )
        else:
            for pendiente in eventos:
                self.queue.mark_failed(pendiente.evento.event_id, f"backend respondió {response.status_code}")