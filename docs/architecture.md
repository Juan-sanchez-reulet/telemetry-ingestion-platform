# Architecture — Physical Systems Telemetry Platform

![Diagrama de arquitectura](architecture.svg)

## Flujo end-to-end

1. **`SimulatedSource`** genera un `TelemetryEvent` — el contrato de datos inmutable (Pydantic), validado en el momento de creación.
2. **`LocalQueue`** persiste el evento en SQLite **antes** de intentar cualquier envío (garantía "persistencia antes del ACK"). Estados: `pending` / `failed`, con backoff exponencial calculado en el momento de lectura (`retry_count` + `last_attempt_at`).
3. **`SyncWorker`** lee los pendientes, arma un batch, y lo envía por HTTP con autenticación (`X-Api-Key`) al backend. Un rechazo no recuperable (401/403/422 — credencial inválida o batch mal formado) marca los eventos como `permanently_failed` en vez de reintentarlos para siempre; un fallo transitorio (5xx, red caída) sí se reintenta con backoff exponencial, con un tope máximo de 1 hora de espera entre intentos.
4. **FastAPI** valida la API key (comparada por hash SHA-256, nunca en texto plano), aplica rate limiting (60/min por device), valida el tamaño del batch, y hace **UPSERT** por `(event_id, timestamp)` en PostgreSQL — la idempotencia del lado servidor que cierra la garantía at-least-once.
5. **PostgreSQL + TimescaleDB**: hypertable particionada por tiempo, con índices automáticos para queries de series temporales.
6. **`ml-foundations`** (repo separado) consume datos vía `GET /events`, con paginación y límite de tamaño.
7. **`GET /metrics`** expone observabilidad (autenticado con la misma API key por device): latencia p50/p95, retry rate, duplicates, gaps por device, samples/s, health por device.

## Por qué esta arquitectura, no otra

Ver [ADRs](adrs/) para el razonamiento detallado de cada decisión (SQLite en edge, Postgres+Timescale en backend, REST sobre gRPC/MQTT, at-least-once sobre exactly-once, clave primaria compuesta en la hypertable, etc.)

## Garantías del sistema

| Garantía | Mecanismo |
|---|---|
| Ningún evento se pierde en un crash del proceso edge | SQLite persiste antes de intentar sync; probado con `test_recuperacion_tras_crash_simulado` |
| Ningún evento se duplica en el backend | `event_id` UUID + `ON CONFLICT DO NOTHING` |
| Detección de eventos perdidos | `sequence_number` por device + métrica de gaps (`LAG()` en Postgres) |
| Reintentos no saturan la red ni el backend | Backoff exponencial persistido, no en memoria |
| Solo dispositivos autorizados pueden escribir | API key por device, validada antes de tocar la DB |
| El sistema no se satura por abuso | Rate limiting (60/min por API key) + límite de tamaño de batch (500 eventos) |
| Trazabilidad completa de accesos | Audit log: éxitos, rechazos de auth, rechazos de rate limit |

## Deuda técnica conocida (ver PRD para detalle completo)

- `GET /metrics` reutiliza la autenticación por device (cualquier device válido ve métricas globales) — no hay un rol de "admin" separado
- Métricas sin desglose por dispositivo (excepto health) ni pre-agregación (Timescale continuous aggregates no aprovechados)
- TLS documentado, no implementado con certificados reales (alcance de julio)
- SQLite sin política explícita ante disco lleno más allá de fallar con excepción controlada

### Resuelto desde la primera versión de este documento
- ~~`GET /metrics` sin autenticación~~ — ahora exige `X-Api-Key` válida
- ~~API keys almacenadas en texto plano~~ — ahora se guarda solo su hash SHA-256
- ~~Backoff exponencial sin tope~~ — capado a 1 hora (ver ADR 005)
- ~~Errores 4xx y 5xx tratados igual en los reintentos~~ — un 401/403/422 ya no se reintenta indefinidamente (ver ADR 005)
