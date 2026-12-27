import hashlib
import sqlite3
import time
from shared.telemetry_event import TelemetryEvent
from edge.queue.models import EventoPendiente
class LocalQueue:
    # Tope máximo de backoff exponencial (ver ADR 005): sin este límite,
    # `1 * 2**retry_count` supera los 12 días con retry_count=20, reintentando
    # cada vez más raro un fallo que quizás ya se resolvió hace tiempo.
    MAX_BACKOFF_SECONDS = 3600

    def __init__(self, db_path: str = "queue.db"):
        self.db_path = db_path
        self._crear_tabla()

    def _crear_tabla(self):
        conn = sqlite3.connect(self.db_path)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS events (
                event_id TEXT PRIMARY KEY,
                device_id TEXT NOT NULL,
                sequence_number INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                payload_json TEXT NOT NULL,
                retry_count INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                last_attempt_at REAL,
                created_at REAL NOT NULL,
                synced_at REAL
            )
        """)
        conn.commit()
        conn.close()
    def enqueue(self, evento) -> None:
        conn = sqlite3.connect(self.db_path)
        conn.execute(
            """
            INSERT INTO events (event_id, device_id, sequence_number, status, payload_json, retry_count, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                str(evento.event_id),
                evento.device_id,
                evento.sequence_number,
                "pending",
                evento.model_dump_json(),
                0,
                time.time(),
            ),
        )
        conn.commit()
        conn.close()

    def get_pending(self, limit: int) -> list:
        conn = sqlite3.connect(self.db_path)
        cursor = conn.execute(
            """
            SELECT device_id, payload_json, retry_count, last_attempt_at, status FROM events
            WHERE status = 'pending' OR status = 'failed'
            ORDER BY created_at ASC
            """
        )
        filas = cursor.fetchall()
        conn.close()

        resultado = []
        for device_id, payload_json, retry_count, last_attempt_at, status in filas:
            if status == "pending" or (status == "failed" and self._listo_para_reintento(device_id, retry_count, last_attempt_at)):
                evento = TelemetryEvent.model_validate_json(payload_json)
                resultado.append(EventoPendiente(evento=evento, retry_count=retry_count))

        return resultado[:limit]
    
    def _listo_para_reintento(self, device_id: str, retry_count: int, last_attempt_at: float) -> bool:
        return time.time() >= last_attempt_at + self._espera(device_id, retry_count)

    def _espera(self, device_id: str, retry_count: int) -> float:
        """Backoff exponencial con jitter: entre el 50% y el 100% de la espera base.

        El jitter evita que todos los dispositivos vuelvan a la vez cuando el
        backend se recupera. Sale de un hash y no de `random` porque la espera se
        recalcula en cada lectura: con un valor nuevo cada vez, bastaría una
        tirada baja para adelantar el reintento. Depende del device y no del
        evento para que un batch que falló junto se reintente junto.
        """
        base = min(2 ** min(retry_count, 32), self.MAX_BACKOFF_SECONDS)
        digest = hashlib.sha256(f"{device_id}:{retry_count}".encode()).digest()
        fraccion = int.from_bytes(digest[:8], "big") / 2**64
        return base * (0.5 + 0.5 * fraccion)

    def mark_synced(self, event_id) -> None:
        conn = sqlite3.connect(self.db_path)
        cursor = conn.execute(
            """
            UPDATE events
            SET status = 'synced', synced_at = ?
            WHERE event_id = ?
            """,
            (time.time(), str(event_id)),
        )
        conn.commit()
        conn.close()
        if cursor.rowcount == 0:
            raise ValueError(f"No existe evento pendiente con event_id={event_id}")
    
    def mark_failed(self, event_id, error_msg: str) -> None:
        conn = sqlite3.connect(self.db_path)
        cursor = conn.execute(
            """
            UPDATE events
            SET status = 'failed', retry_count = retry_count + 1, last_error = ?, last_attempt_at = ?
            WHERE event_id = ?
            """,
            (error_msg, time.time(), str(event_id)),
        )
        conn.commit()
        conn.close()

        if cursor.rowcount == 0:
            raise ValueError(f"No existe evento pendiente con event_id={event_id}")

    def mark_permanently_failed(self, event_id, error_msg: str) -> None:
        """Estado terminal: el evento no vuelve a aparecer en get_pending().

        Para fallos que ningún reintento va a resolver por sí solo (ej. API
        key rechazada) — a diferencia de `mark_failed`, que asume que el
        problema es transitorio y programa un reintento futuro.
        """
        conn = sqlite3.connect(self.db_path)
        cursor = conn.execute(
            """
            UPDATE events
            SET status = 'permanently_failed', last_error = ?, last_attempt_at = ?
            WHERE event_id = ?
            """,
            (error_msg, time.time(), str(event_id)),
        )
        conn.commit()
        conn.close()

        if cursor.rowcount == 0:
            raise ValueError(f"No existe evento pendiente con event_id={event_id}")

    def contar_pendientes(self) -> int:
        conn = sqlite3.connect(self.db_path)
        cursor = conn.execute("SELECT COUNT(*) FROM events WHERE status IN ('pending', 'failed')")
        total = cursor.fetchone()[0]
        conn.close()
        return total