# Arquitectura de ATLAS

![Diagrama de arquitectura](architecture.svg)

## Flujo end-to-end

1. **`SimulatedSource`** genera un `TelemetryEvent` — el contrato de datos inmutable (Pydantic), validado en el momento de creación.
2. **`LocalQueue`** persiste el evento en SQLite **antes** de intentar cualquier envío (garantía "persistencia antes del ACK"). Estados: `pending` / `failed`, con backoff exponencial calculado en el momento de lectura (`retry_count` + `last_attempt_at`).
3. **`SyncWorker`** lee los pendientes, arma un batch, y lo envía por HTTP con autenticación (`X-Api-Key`) al backend. Antes de enviar comprueba con `GET /identity` que la clave es la de ese dispositivo; si no lo es, o recibe un 401/403, pausa los envíos y conserva los eventos hasta que la clave sea correcta. Un batch mal formado (422) se marca como `permanently_failed`; un fallo transitorio (5xx, red caída) sí se reintenta con backoff exponencial, con un tope máximo de 1 hora de espera entre intentos.
4. **FastAPI** obtiene la identidad de la API key (comparada por hash SHA-256), aplica rate limiting (60/min por clave), rechaza los eventos inválidos o firmados como otro dispositivo, y publica el resto en **Redpanda** con `device_id` como clave de partición. Responde `202` cuando están en disco (ver [ADR 008](adrs/008-redpanda-y-contrapresion.md)). Si el atraso supera el máximo, responde `503`.
5. **Consumidor** (`python -m backend.consumidor`, uno o varios): guarda cada lote en **una transacción** y confirma el offset después del commit. La unicidad de `(device_id, event_id)` vive en la tabla `event_ids` (ver [ADR 007](adrs/007-identidad-idempotencia-y-rls.md)).
6. **PostgreSQL + TimescaleDB**: hypertable particionada por tiempo, con índices automáticos para queries de series temporales.
7. **`ml-foundations`** (repo separado) consume datos vía `GET /events` con una clave de operador, con paginación y límite de tamaño.
8. **`GET /metrics`** expone observabilidad (autenticado con la misma API key por device): latencia de ingesta y de procesamiento p50/p95/p99, atraso por partición (operadores), retry rate, duplicates, gaps por device, samples/s, health por device.
9. **`gemelo/`** reproduce grabaciones reales y las de un coche simulado como dos dispositivos más. Después lee ambas con una clave de operador, iguala sus relojes y mide las diferencias (ver [ADR 009](adrs/009-coche-real-y-simulado.md)).
10. **Analizador** (`python -m backend.analizador`): hace esa comparación en cuanto un viaje está completo, guarda el resultado en `comparaciones` y decide los avisos. **`/panel`** los muestra (ver [ADR 010](adrs/010-anomalias-y-panel.md)).
11. **Latidos**: cada proceso anota su CPU, memoria y errores en `procesos`, y `python -m backend.salud` lo hace por Postgres y Redpanda. Un operador los ve en el panel (ver [ADR 011](adrs/011-salud-de-los-procesos.md)).

## Por qué esta arquitectura, no otra

Ver [ADRs](adrs/) para el razonamiento detallado de cada decisión (SQLite en edge, Postgres+Timescale en backend, REST sobre gRPC/MQTT, at-least-once sobre exactly-once, clave primaria compuesta en la hypertable, etc.)

## Garantías del sistema

| Garantía | Mecanismo |
|---|---|
| Ningún evento se pierde en un crash del proceso edge | SQLite persiste antes de intentar sync; probado con `test_recuperacion_tras_crash_simulado` |
| Ningún evento aceptado se pierde | Redpanda escribe a disco antes del `202`; el offset se confirma después del commit en Postgres; lo que Postgres no admite se aparta en `telemetry.events.dlq` |
| Los eventos de un dispositivo conservan su orden de llegada | Partición por `device_id`, y el edge no adelanta eventos nuevos a uno que espera reintento |
| Ningún evento se duplica en el backend | Clave única `(device_id, event_id)` en `event_ids`, en la misma transacción |
| Detección de eventos perdidos | `sequence_number` por device + métrica de gaps (`LAG()` en Postgres) |
| Reintentos no saturan la red ni el backend | Backoff exponencial persistido, no en memoria |
| Solo dispositivos autorizados pueden escribir | API key por device, validada antes de tocar la DB |
| El sistema no se satura por abuso | Rate limiting (60/min por API key) + límite de tamaño de batch (500 eventos) |
| Trazabilidad completa de accesos | Audit log: éxitos, rechazos de auth, rechazos de rate limit |

## Deuda técnica conocida (ver PRD para detalle completo)

- Redpanda con un solo nodo: tolera caídas del proceso, no la pérdida del disco
- Métricas sin desglose por dispositivo (excepto health) ni pre-agregación (Timescale continuous aggregates no aprovechados)
- TLS documentado, no implementado con certificados reales (alcance de julio)
- SQLite sin política explícita ante disco lleno más allá de fallar con excepción controlada

### Resuelto desde la primera versión de este documento
- ~~`GET /metrics` sin autenticación~~ — ahora exige `X-Api-Key` válida
- ~~API keys almacenadas en texto plano~~ — ahora se guarda solo su hash SHA-256
- ~~Backoff exponencial sin tope~~ — capado a 1 hora (ver ADR 005)
- ~~Errores 4xx y 5xx tratados igual en los reintentos~~ — un 422 no se reintenta y un 401/403 pausa los envíos (ver ADR 008)
