import logging
from datetime import datetime

import psycopg2
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, field_validator
from slowapi import Limiter
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address

from backend.audit import registrar_auditoria
from backend.auth import Identidad, hashear_api_key, validar_api_key
from backend.db.session import PoolAgotado, pool
from backend.ingesta import guardar_batch, validar_eventos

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
    

@app.exception_handler(PoolAgotado)
@app.exception_handler(psycopg2.OperationalError)
@app.exception_handler(psycopg2.InterfaceError)
def manejador_base_no_disponible(request, exc):
    # 503 y no 500: es transitorio y el edge debe reintentar. Nada del batch
    # quedó confirmado o, si el fallo llegó durante el commit, la idempotencia
    # absorbe el reenvío.
    logger.warning("Base de datos no disponible en %s: %s", request.url.path, type(exc).__name__)
    return JSONResponse(
        status_code=503,
        headers={"Retry-After": "1"},
        content={"detail": "Servicio saturado o base de datos no disponible, reintenta más tarde"},
    )


# `def` y no `async def`: escribe en la base de datos, y dentro del event loop
# bloquearía todas las demás peticiones de la instancia.
@app.exception_handler(RateLimitExceeded)
def manejador_rate_limit(request, exc):
    api_key = request.headers.get("X-Api-Key")
    # Nunca se registra la API key en texto plano, ni siquiera en el audit log:
    # un hash truncado alcanza para correlacionar peticiones del mismo device
    # sin persistir la credencial en claro en una tabla de auditoría.
    referencia = hashear_api_key(api_key)[:12] if api_key else "sin_api_key"
    try:
        with pool.conexion() as conn:
            registrar_auditoria(conn, [(None, "POST /events/batch", "rejected_rate_limit", f"api_key_hash={referencia}")])
    except (PoolAgotado, psycopg2.Error):
        # El rechazo es válido aunque no se pueda auditar.
        logger.warning("No se pudo auditar un rechazo por rate limit (api_key_hash=%s)", referencia)
    return JSONResponse(status_code=429, content={"detail": "Demasiadas peticiones, reintenta más tarde"})


def _autenticar(api_key: str, accion: str) -> Identidad:
    with pool.conexion() as conn:
        identidad = validar_api_key(conn, api_key)
        if identidad is None:
            registrar_auditoria(conn, [(None, accion, "rejected_auth", "API key inválida")])
    if identidad is None:
        raise HTTPException(status_code=401, detail="API key inválida")
    return identidad


@app.post("/events/batch")
@limiter.limit("60/minute")
def receive_batch(request: Request, batch: BatchRequest, x_api_key: str = Header(...)):
    identidad = _autenticar(x_api_key, "POST /events/batch")
    if identidad.es_operador:
        raise HTTPException(status_code=403, detail="Un operador solo puede leer")
    filas, rechazados = validar_eventos(batch.events, identidad.id)
    with pool.sesion(identidad) as conn:
        resultados = guardar_batch(conn, identidad.id, filas, rechazados)
    # La respuesta se construye después del commit: un `synced` siempre está en disco.
    return {"results": resultados}


MAX_LIMIT = 10_000


@app.get("/events")
def get_events(
    device_id: str,
    from_: datetime,
    to: datetime,
    limit: int = Query(100, ge=1),
    offset: int = Query(0, ge=0),
    x_api_key: str = Header(...),
):
    identidad = _autenticar(x_api_key, "GET /events")
    # RLS ya devolvería cero filas. El 403 explica el motivo a quien pregunta.
    if not identidad.es_operador and identidad.id != device_id:
        raise HTTPException(status_code=403, detail="Un dispositivo solo puede leer sus propios eventos")
    limit = min(limit, MAX_LIMIT)

    with pool.sesion(identidad) as conn, conn.cursor() as cursor:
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
    # Mismas consultas para todos: RLS decide el alcance. Un dispositivo ve sus
    # métricas; un operador, las de toda la plataforma.
    identidad = _autenticar(x_api_key, "GET /metrics")
    with pool.sesion(identidad) as conn, conn.cursor() as cursor:
        return _calcular_metricas(cursor)


def _calcular_metricas(cursor) -> dict:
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

    return {
        "ingestion_latency_seconds": {"p50": p50, "p95": p95},
        "retry_rate": retry_rate,
        "duplicates_total": duplicates,
        "gaps_por_device": gaps_por_device,
        "samples_per_second": samples_por_segundo,
        "device_health": health,
    }
