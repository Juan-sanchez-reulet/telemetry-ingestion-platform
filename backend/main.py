import logging

from fastapi import FastAPI
from pydantic import BaseModel
import psycopg2
import psycopg2.extras
from backend.db.session import get_connection
from fastapi import FastAPI, Header, HTTPException
from backend.auth import validar_api_key, hashear_api_key
from pydantic import BaseModel, field_validator
from fastapi.exceptions import RequestValidationError
from slowapi import Limiter
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded
from fastapi import Request
from fastapi.responses import JSONResponse
from backend.audit import registrar_auditoria

logger = logging.getLogger(__name__)

app = FastAPI()


limiter = Limiter(key_func=lambda request: request.headers.get("X-Api-Key", get_remote_address(request)))
app.state.limiter = limiter

MAX_BATCH_SIZE = 500


class BatchRequest(BaseModel):
    events: list[dict]

    @field_validator("events")
    @classmethod
    def limitar_tamano_batch(cls, v):
        if len(v) > MAX_BATCH_SIZE:
            raise ValueError(f"El batch excede el máximo permitido de {MAX_BATCH_SIZE} eventos")
        return v
    

@app.exception_handler(RateLimitExceeded)
async def manejador_rate_limit(request, exc):
    api_key = request.headers.get("X-Api-Key")
    # Nunca se registra la API key en texto plano, ni siquiera en el audit log:
    # un hash truncado alcanza para correlacionar peticiones del mismo device
    # sin persistir la credencial en claro en una tabla de auditoría.
    referencia = hashear_api_key(api_key)[:12] if api_key else "sin_api_key"
    registrar_auditoria(None, "POST /events/batch", "rejected_rate_limit", f"api_key_hash={referencia}")
    return JSONResponse(status_code=429, content={"detail": "Demasiadas peticiones, reintenta más tarde"})


@app.post("/events/batch")
@limiter.limit("60/minute")
def receive_batch(request: Request, batch: BatchRequest, x_api_key: str = Header(...)):
    device_id_autenticado = validar_api_key(x_api_key)
    if device_id_autenticado is None:
        registrar_auditoria(None, "POST /events/batch", "rejected_auth", "API key inválida")
        raise HTTPException(status_code=401, detail="API key inválida")

    results = []
    conn = get_connection()
    cursor = conn.cursor()

    for evento in batch.events:
        try:
            cursor.execute(
                """
                INSERT INTO events (event_id, device_id, sequence_number, timestamp, signal_type, source_type, payload, schema_version, retry_count_al_llegar)
                VALUES (%s, %s, %s, to_timestamp(%s), %s, %s, %s, %s, %s)
                ON CONFLICT (event_id, timestamp) DO NOTHING
                RETURNING event_id
                """,
                (
                    evento["event_id"],
                    evento["device_id"],
                    evento["sequence_number"],
                    evento["timestamp"],
                    evento["signal_type"],
                    evento["source_type"],
                    psycopg2.extras.Json(evento["payload"]),
                    evento["schema_version"],
                    evento.get("retry_count_al_llegar", 0),
                ),
            )
            fue_insertado = cursor.fetchone() is not None
            conn.commit()

            if fue_insertado:
                results.append({"event_id": evento["event_id"], "status": "synced"})
            else:
                registrar_auditoria(device_id_autenticado, "POST /events/batch", "duplicate", evento["event_id"])
                results.append({"event_id": evento["event_id"], "status": "duplicate"})

        except Exception:
            conn.rollback()
            event_id_conocido = evento.get("event_id", "desconocido")
            # El detalle real de la excepción (que puede incluir texto interno
            # de Postgres) se registra solo en el log del servidor, nunca en
            # la respuesta HTTP — un caller no debe recibir detalles internos.
            logger.exception("Error al insertar evento %s", event_id_conocido)
            results.append({
                "event_id": event_id_conocido,
                "status": "rejected",
                "error": "evento inválido: revise los campos requeridos",
            })

    conn.close()
    registrar_auditoria(device_id_autenticado, "POST /events/batch", "accepted", f"{len(batch.events)} eventos procesados")
    return {"results": results}
MAX_LIMIT = 10_000


@app.get("/events")
def get_events(device_id: str, from_: str, to: str, limit: int = 100, offset: int = 0):
    limit = min(limit, MAX_LIMIT)

    conn = get_connection()
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT event_id, device_id, sequence_number, timestamp, signal_type, source_type, payload, schema_version
        FROM events
        WHERE device_id = %s AND timestamp BETWEEN %s AND %s
        ORDER BY timestamp ASC
        LIMIT %s OFFSET %s
        """,
        (device_id, from_, to, limit, offset),
    )
    filas = cursor.fetchall()
    conn.close()

    eventos = []
    for event_id, dev_id, seq, ts, sig, src, payload, ver in filas:
        eventos.append({
            "event_id": str(event_id),
            "device_id": dev_id,
            "sequence_number": seq,
            "timestamp": ts.isoformat(),
            "signal_type": sig,
            "source_type": src,
            "payload": payload,
            "schema_version": ver,
        })

    return {"events": eventos, "count": len(eventos)}

@app.exception_handler(RequestValidationError)
async def manejador_errores_validacion(request, exc):
    errores_limpios = [
        {"loc": e["loc"], "msg": e["msg"]}
        for e in exc.errors()
    ]
    return JSONResponse(status_code=422, content={"detail": errores_limpios})

@app.get("/metrics")
def get_metrics(x_api_key: str = Header(...)):
    # Requiere la misma API key por device que /events/batch. No es un rol de
    # "admin" separado (cualquier device autenticado ve métricas globales) —
    # una limitación conocida y documentada, no un diseño final de RBAC.
    if validar_api_key(x_api_key) is None:
        registrar_auditoria(None, "GET /metrics", "rejected_auth", "API key inválida")
        raise HTTPException(status_code=401, detail="API key inválida")

    conn = get_connection()
    cursor = conn.cursor()

    # Ingestion latency p50/p95
    cursor.execute("""
        SELECT
            percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (received_at - timestamp))),
            percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (received_at - timestamp)))
        FROM events
    """)
    p50, p95 = cursor.fetchone()

    # Retry rate
    cursor.execute("""
        SELECT COUNT(*) FILTER (WHERE retry_count_al_llegar > 0)::float / NULLIF(COUNT(*), 0)
        FROM events
    """)
    retry_rate = cursor.fetchone()[0]

    # Duplicates
    cursor.execute("SELECT COUNT(*) FROM audit_log WHERE result = 'duplicate'")
    duplicates = cursor.fetchone()[0]

    # Gaps por dispositivo
    cursor.execute("""
        SELECT device_id, COUNT(*) FROM (
            SELECT device_id, sequence_number,
                   sequence_number - LAG(sequence_number) OVER (PARTITION BY device_id ORDER BY sequence_number) AS salto
            FROM events
        ) sub
        WHERE salto > 1
        GROUP BY device_id
    """)
    gaps_por_device = {device_id: total for device_id, total in cursor.fetchall()}

    # Samples/s
    cursor.execute("""
        SELECT COUNT(*)::float / 60
        FROM events
        WHERE received_at > now() - INTERVAL '1 minute'
    """)
    samples_por_segundo = cursor.fetchone()[0]

    # Health por dispositivo
    cursor.execute("""
        SELECT device_id, MAX(received_at),
               CASE WHEN MAX(received_at) > now() - INTERVAL '5 minutes' THEN 'healthy' ELSE 'stale' END
        FROM events
        GROUP BY device_id
    """)
    health = [
        {"device_id": d, "ultimo_evento": t.isoformat(), "estado": e}
        for d, t, e in cursor.fetchall()
    ]

    conn.close()

    return {
        "ingestion_latency_seconds": {"p50": p50, "p95": p95},
        "retry_rate": retry_rate,
        "duplicates_total": duplicates,
        "gaps_por_device": gaps_por_device,
        "samples_per_second": samples_por_segundo,
        "device_health": health,
    }