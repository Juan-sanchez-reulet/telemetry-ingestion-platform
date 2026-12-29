import logging
from contextlib import asynccontextmanager
from datetime import datetime
from hashlib import sha256
from base64 import b64encode
from pathlib import Path

import psycopg2
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, field_validator
from slowapi import Limiter
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address

from backend.auth import Autenticador, Identidad, hashear_api_key
from backend.broker import (
    ATRASO_MAXIMO, BrokerNoDisponible, Saturado, mensaje_auditoria, publicador, vigilante,
)
from backend.db.session import API, PoolAgotado, pool
from backend.ingesta import ACCION, preparar_batch
from backend.salud import Latido, leer_procesos

logger = logging.getLogger(__name__)


@asynccontextmanager
async def ciclo_de_vida(_app):
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s")
    vigilante.iniciar()
    latido = Latido("api", API).iniciar()
    yield
    latido.detener()
    vigilante.detener()


app = FastAPI(lifespan=ciclo_de_vida)
autenticar = Autenticador(pool)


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
    

@app.exception_handler(Saturado)
@app.exception_handler(BrokerNoDisponible)
@app.exception_handler(PoolAgotado)
@app.exception_handler(psycopg2.OperationalError)
@app.exception_handler(psycopg2.InterfaceError)
def manejador_no_disponible(request, exc):
    # 503 y no 500: es transitorio. El edge conserva los eventos en su disco y
    # reintenta. Si parte del batch llegó a Redpanda, la idempotencia lo absorbe.
    logger.warning("No disponible en %s: %s", request.url.path, type(exc).__name__)
    return JSONResponse(
        status_code=503,
        headers={"Retry-After": "1"},
        content={"detail": "Servicio saturado o no disponible, reintenta más tarde"},
    )


@app.exception_handler(RateLimitExceeded)
async def manejador_rate_limit(request, exc):
    api_key = request.headers.get("X-Api-Key")
    # Nunca se registra la API key en texto plano, ni siquiera en el audit log:
    # un hash truncado alcanza para correlacionar peticiones del mismo device
    # sin persistir la credencial en claro en una tabla de auditoría.
    referencia = hashear_api_key(api_key)[:12] if api_key else "sin_api_key"
    publicador.publicar_sin_esperar(*mensaje_auditoria(
        None, ACCION, "rejected_rate_limit", f"api_key_hash={referencia}"))
    return JSONResponse(status_code=429, content={"detail": "Demasiadas peticiones, reintenta más tarde"})


def _autenticar(api_key: str, accion: str) -> Identidad:
    identidad = autenticar(api_key)
    if identidad is None:
        publicador.publicar_sin_esperar(*mensaje_auditoria(None, accion, "rejected_auth", "API key inválida"))
        raise HTTPException(status_code=401, detail="API key inválida")
    return identidad


@app.get("/identity")
def get_identity(x_api_key: str = Header(...)):
    """De quién es la clave. El edge lo comprueba antes de enviar nada."""
    identidad = _autenticar(x_api_key, "GET /identity")
    return {"role": identidad.rol, "id": identidad.id}


@app.post("/events/batch", status_code=202)
@limiter.limit("60/minute")
def receive_batch(request: Request, batch: BatchRequest, x_api_key: str = Header(...)):
    identidad = _autenticar(x_api_key, ACCION)
    if identidad.es_operador:
        raise HTTPException(status_code=403, detail="Un operador solo puede leer")
    vigilante.comprobar()
    mensajes, resultados = preparar_batch(batch.events, identidad.id)
    publicador.publicar(mensajes)
    # `accepted`: está en el disco de Redpanda y llegará a Postgres. No significa
    # que ya se pueda consultar.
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
        metricas = _calcular_metricas(cursor)
        if identidad.es_operador:
            metricas["components"] = leer_procesos(cursor)
    if identidad.es_operador:
        metricas["backlog"] = {
            "events": vigilante.atraso, "max_events": ATRASO_MAXIMO, "rejecting": vigilante.saturado,
            "by_partition": vigilante.atraso_por_particion,
        }
    return metricas


def _calcular_metricas(cursor) -> dict:
    # Del sensor a la API, y de la API a Postgres (solo tiene sentido en lo reciente).
    cursor.execute("""
        SELECT
            percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (
                ORDER BY EXTRACT(EPOCH FROM (received_at - timestamp))),
            percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (
                ORDER BY EXTRACT(EPOCH FROM (persisted_at - received_at)))
                FILTER (WHERE persisted_at > now() - INTERVAL '5 minutes')
        FROM events
    """)
    ingesta, procesamiento = (
        dict(zip(("p50", "p95", "p99"), valores or (None, None, None))) for valores in cursor.fetchone()
    )

    # Retry rate
    cursor.execute("""
        SELECT COUNT(*) FILTER (WHERE retry_count_al_llegar > 0)::float / NULLIF(COUNT(*), 0)
        FROM events
    """)
    retry_rate = cursor.fetchone()[0]

    # Duplicates
    cursor.execute("SELECT COUNT(*) FROM audit_log WHERE result = 'duplicate'")
    duplicates = cursor.fetchone()[0]

    # Rechazos: clave inválida, demasiadas peticiones o eventos no válidos
    cursor.execute("""
        SELECT result, COUNT(*) FROM audit_log
        WHERE result LIKE 'rejected%' AND created_at > now() - INTERVAL '1 hour'
        GROUP BY result
    """)
    rechazos = dict(cursor.fetchall())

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
        "ingestion_latency_seconds": ingesta,
        "processing_delay_seconds": procesamiento,
        "retry_rate": retry_rate,
        "duplicates_total": duplicates,
        "rejections_last_hour": rechazos,
        "gaps_por_device": gaps_por_device,
        "samples_per_second": samples_por_segundo,
        "device_health": health,
    }


@app.get("/comparisons")
def get_comparisons(limit: int = Query(100, ge=1, le=1000), x_api_key: str = Header(...)):
    """Últimos viajes comparados con su simulación. RLS decide cuáles se ven."""
    identidad = _autenticar(x_api_key, "GET /comparisons")
    with pool.sesion(identidad) as conn, conn.cursor() as cursor:
        cursor.execute("""
            SELECT device_id, replay, recording, inicio, resultado - 'traza', avisos
            FROM comparaciones ORDER BY inicio DESC, device_id LIMIT %s
        """, (limit,))
        filas = cursor.fetchall()
    return {"comparisons": [
        {"device_id": d, "replay": p, "recording": g, "started_at": i.isoformat(), "result": r, "alerts": a}
        for d, p, g, i, r, a in filas
    ]}


@app.get("/comparisons/trace")
def get_comparison_trace(device_id: str, replay: str, recording: str, x_api_key: str = Header(...)):
    """Velocidad de giro real y simulada de un viaje, ya alineadas, a 10 Hz."""
    identidad = _autenticar(x_api_key, "GET /comparisons/trace")
    with pool.sesion(identidad) as conn, conn.cursor() as cursor:
        cursor.execute("""
            SELECT resultado -> 'traza' FROM comparaciones
            WHERE device_id = %s AND replay = %s AND recording = %s
        """, (device_id, replay, recording))
        fila = cursor.fetchone()
    # Igual si no existe que si es de otro: no se revela cuál de las dos.
    if fila is None:
        raise HTTPException(status_code=404, detail="Viaje no encontrado")
    return {"trace": fila[0]}


PANEL = (Path(__file__).parent / "panel.html").read_text()
_script = PANEL.split("<script>")[1].split("</script>")[0]
CSP_PANEL = (
    "default-src 'none'; connect-src 'self'; style-src 'unsafe-inline'; frame-ancestors 'none'; "
    f"base-uri 'none'; form-action 'none'; script-src 'sha256-{b64encode(sha256(_script.encode()).digest()).decode()}'"
)


@app.get("/panel", response_class=HTMLResponse)
def get_panel():
    """La página no contiene datos: los pide con la clave que escriba quien la abra."""
    return HTMLResponse(PANEL, headers={
        "Content-Security-Policy": CSP_PANEL, "Referrer-Policy": "no-referrer", "Cache-Control": "no-store",
    })
