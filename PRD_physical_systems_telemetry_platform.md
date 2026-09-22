# PRD — Physical Systems Telemetry Platform

**Proyecto SE #1 · Julio 2026**
**Autor:** Juan (Lucas Sánchez)
**Estado:** Edge, Backend (Fase D), Seguridad (Fase E), Observabilidad (Fase F), Failure tests + demo (Fase G) y Property tests + CI (Fase H) cerrados por completo con evidencia real. Fase I en progreso: README, architecture diagram y 5 ADRs completados. Siguiente: load test y runbook

---

### Fase H — Property tests + CI (🔶 en progreso)

**Concepto clave para el usuario:** un property test no prueba un caso concreto (como los tests de ejemplo ya escritos) — define una propiedad que debe cumplirse para *cualquier* input válido, y la librería (`hypothesis`) genera cientos de casos aleatorios automáticamente, incluyendo bordes que un humano no pensaría a mano.

**✅ Property test 1 — round-trip de serialización** (`tests/property/test_telemetry_event_properties.py`)
- `@given(...)` genera `device_id` (texto arbitrario, incluye Unicode/casos raros), `sequence_number`, `timestamp`, `lat`/`lon` aleatorios dentro de rangos válidos
- Confirma `TelemetryEvent` → JSON → `TelemetryEvent` sin pérdida, para cientos de combinaciones generadas automáticamente

**✅ Property test 2 — idempotencia de `LocalQueue`** (`tests/property/test_local_queue_properties.py`)
- Confirma que reencolar el mismo evento (mismo `event_id`) siempre rechaza el duplicado y nunca deja más de una fila, sin importar el contenido del evento (device_id/sequence_number/payload aleatorios)
- **Bug de infraestructura de testing encontrado y corregido**: usar el fixture `tmp_path` de pytest dentro de un test con `@given(...)` dispara `FailedHealthCheck` de Hypothesis — `tmp_path` es de alcance por-función, pero Hypothesis ejecuta la función cientos de veces internamente en una sola llamada de pytest, así que el fixture nunca se renueva entre ejemplos generados (riesgo real de bugs sutiles por compartir estado entre casos que deberían ser independientes)
- **Corrección**: reemplazar `tmp_path` por `tempfile.gettempdir()` + `uuid4()` generado dentro del propio cuerpo del test, con limpieza manual (`os.remove`) al final de cada ejemplo, ya que se pierde la limpieza automática que daba `tmp_path`
- `@settings(max_examples=50)` — limitado desde el default de Hypothesis por rendimiento, ya que cada ejemplo crea un archivo SQLite real (más costoso que el test de serialización, que es en memoria)

**Incidente de entorno resuelto, documentado por su valor pedagógico:**
- `pip freeze` devolvía cientos de librerías ajenas al proyecto (torch, streamlit, langchain...) — causa: Anaconda/Conda con auto-activación de `base` interfiriendo con el `.venv` del proyecto, contaminando instalaciones
- Corrección: `conda config --set auto_activate_base false` (evita autoactivación futura), `.venv` recreado desde cero tras verificar con `which python3`/`which pip` que la ruta activa era la correcta, reinstalación limpia de solo las dependencias reales del proyecto
- **Regla de higiene adoptada para todos los proyectos futuros del usuario**: un solo tipo de entorno por proyecto (venv puro para ingeniería/backend, Conda dedicado para notebooks de ML pesados), nunca ambos activos simultáneamente; verificar el entorno activo en el prompt antes de cualquier `pip install`
- `requirements.txt` final, limpio: fastapi, uvicorn, pydantic, psycopg2-binary, requests, pytest, hypothesis, slowapi, python-dotenv, httpx + dependencias transitivas

**CI — GitHub Actions:**
- `.github/workflows/tests.yml` — pipeline en `push`/`pull_request` a `main`
- Levanta Postgres/Timescale como `services:` (mismo patrón que `docker-compose.yml` local, pero efímero en la máquina de CI), con `--health-cmd pg_isready` para esperar a que esté listo antes de continuar
- Pasos: checkout del código, setup de Python 3.12, `pip install -r requirements.txt`, aplicar `schema.sql`, correr `pytest tests/ -v`
- Ejecuta automáticamente toda la suite (unit, integration, property) en un entorno limpio, sin depender de que el usuario recuerde correr los tests manualmente

---

**Fase H — Property tests + CI: CERRADA.**

---

---

## 1. Objetivo

Construir una plataforma edge-to-cloud que capture señales físicas, sobreviva a desconexiones, sincronice eventos de forma fiable y permita replay reproducible.

**Por qué existe este proyecto:**
- Es la cimentación de datos limpios para proyectos futuros de Physical AI (Kalman, control, RL) que dependen de telemetría no corrupta.
- Demuestra dominio de sistemas distribuidos reales: idempotencia, backpressure, consistencia — no solo "saber Python".
- Es la primera pieza de una arquitectura de 4 capas: **este proyecto (SE)** → backend → export API → **ml-foundations (proyecto ML separado, repo distinto)**.

**Relación con ML:** el proyecto ML #1 consume datos de esta plataforma vía API de export/replay. No comparten código ni repo. Comunicación estrictamente por contrato HTTP.

---

## 2. Decisiones de arquitectura ya tomadas (con el porqué)

| Decisión | Elegido | Alternativas descartadas | Por qué |
|---|---|---|---|
| Lenguaje | Python (edge + backend) | Go, C++ | Velocidad de desarrollo para julio; C++ llegará en fases posteriores del roadmap general |
| DB local edge | SQLite | Redis, archivo plano, JSON | Transaccional (ACID), cero configuración, sobrevive crashes sin perder datos |
| DB backend | PostgreSQL + Timescale | MongoDB, InfluxDB | Es SQL real con hypertables optimizadas para series temporales |
| Transporte | HTTP REST (batch) | gRPC, MQTT | Simplicidad suficiente para batch sync; MQTT añade complejidad de broker innecesaria a esta escala |
| Semántica de entrega | At-least-once + idempotencia | Exactly-once, at-most-once | Exactly-once real no existe en sistemas distribuidos; at-least-once + UUID/UPSERT es la solución honesta |
| Clave de idempotencia | `event_id` (UUID) | timestamp, hash de payload | Timestamp puede repetirse (reloj de baja resolución); UUID generado en origen es identidad absoluta |
| Orden de eventos | `sequence_number` por device | orden global | `sequence_number` es local a cada dispositivo; permite detectar gaps por device, no sirve como FIFO global |
| Orden de la cola local | `created_at` (no `sequence_number`) | sequence_number | `sequence_number` no tiene sentido como orden global entre múltiples devices; `created_at` sí refleja FIFO real de llegada a la cola |
| Estados de la cola | `pending` / `synced` / `failed` (sin `sending`) | añadir estado `sending` intermedio | Idempotencia por UUID+UPSERT en backend ya absorbe duplicados por reintento; `sending` solo aportaría valor forense, no funcional, para el alcance de julio |
| Repositorio ML | Separado (`ml-foundations`) | Monorepo | Ciclos de vida distintos (infraestructura vs experimentación); dependencias distintas (no meter PyTorch en el edge) |

---

## 3. Arquitectura (vista de capas)

```
[Sensor/Simulado] → [Edge Collector] → [SQLite Queue] → [Sync Worker]
                                                              ↓
                                                    [FastAPI] → [Postgres/Timescale]
                                                              ↓
                                                      [Query/Export API] → (consumido por ml-foundations)
```

---

## 4. File structure

```
physical-systems-platform/
├── README.md
├── docker-compose.yml
├── pyproject.toml
│
├── shared/
│   └── telemetry_event.py       # ✅ contrato TelemetryEvent
│
├── edge/
│   ├── sources/
│   │   ├── base.py               # ✅ SensorSource (ABC)
│   │   └── simulated.py          # ✅ SimulatedSource
│   ├── queue/
│   │   └── local_queue.py        # 🔶 LocalQueue (SQLite)
│   ├── sync/
│   │   └── sync_worker.py        # ✅ SyncWorker
│   └── main.py                   # ⬜ pendiente
│
├── backend/
│   ├── api/
│   │   └── routes.py             # ⬜ pendiente
│   ├── db/
│   │   ├── models.py             # ⬜ pendiente
│   │   └── session.py            # ⬜ pendiente
│   └── main.py                   # ⬜ pendiente
│
├── tests/
│   ├── unit/                     # ✅ TelemetryEvent, SimulatedSource | 🔶 LocalQueue pendiente
│   ├── integration/              # ⬜ pendiente (requiere Docker + Postgres real)
│   └── property/                 # ⬜ pendiente
│
└── docs/
    ├── architecture.md           # ⬜ pendiente
    └── adrs/                     # ⬜ pendiente
```

---

## 5. Estado detallado por milestone

### ✅ Milestone 1 — `TelemetryEvent` (CERRADO)
**Ubicación:** `shared/telemetry_event.py`

Campos: `event_id` (UUID), `device_id` (str), `sequence_number` (int, ≥1), `timestamp` (float, >0), `signal_type` (Enum: gps/imu/temperature), `source_type` (Enum: obd/camera/esp32/simulated), `payload` (dict), `schema_version` (int, default 1).

Validadores custom:
- `device_id` no vacío
- `payload` no vacío y serializable a JSON

Criterio de cierre cumplido:
- Crea eventos válidos
- Rechaza inválidos con `ValidationError` clara
- Round-trip JSON sin pérdida (`model_dump_json` / `model_validate_json`)
- Tests formales en `tests/unit/test_telemetry_event.py`

**Aprendizaje clave defendible en entrevista:** `event_id` resuelve idempotencia (identidad absoluta); `sequence_number` resuelve orden/detección de gaps por device. No son redundantes — son dos problemas distintos (duplicación vs. pérdida/orden).

---

### ✅ Milestone 2 — `SensorSource` (CERRADO)
**Ubicación:** `edge/sources/base.py`, `edge/sources/simulated.py`

- `SensorSource(ABC)` con `@abstractmethod read() -> TelemetryEvent`
- `SimulatedSource` concreta: genera GPS con ruido, `sequence_number` incremental como estado de instancia (`self._sequence_number`)
- Tests en `tests/unit/test_simulated_source.py`: incremento correcto, `event_id` único por lectura, `device_id` consistente

**Aprendizaje clave:** `ABC` + `@abstractmethod` impide instanciar la clase base directamente (`TypeError` en tiempo de ejecución) — falla rápido si una subclase futura olvida implementar `read()`.

---

### ✅ Milestone 3 — `LocalQueue` (CERRADO)
**Ubicación:** `edge/queue/local_queue.py`

**Schema SQLite (final):**
```sql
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
);
```

**Métodos implementados:**
- ✅ `enqueue(evento)` — INSERT con placeholders (`?`), rechaza duplicados vía `PRIMARY KEY` → `IntegrityError`
- ✅ `get_pending(limit)` — SELECT trae `pending` + `failed`, filtra en Python por backoff exponencial (`_listo_para_reintento`), aplica `limit` tras filtrar, reconstruye `TelemetryEvent` desde `payload_json`
- ✅ `mark_synced(event_id)` — UPDATE status + synced_at, detecta `event_id` inexistente vía `cursor.rowcount == 0` → `ValueError`
- ✅ `mark_failed(event_id, error_msg)` — UPDATE status + `retry_count = retry_count + 1` (atómico) + last_error + last_attempt_at, misma detección de inexistente
- ✅ `_listo_para_reintento(retry_count, last_attempt_at)` — backoff exponencial: `espera = 1 * (2 ** retry_count)`, compara contra `time.time()`

**Cierre de Milestone 3:**
- ✅ Tests formales en `tests/unit/test_local_queue.py` (9 tests): fixture `cola` con `tmp_path` (DB temporal por test), cobertura de enqueue/duplicados/orden FIFO/limit/mark_synced/mark_failed/backoff exponencial (evento failed reciente no reaparece; evento failed con backoff cumplido sí reaparece, simulado retrocediendo `last_attempt_at` en vez de usar `time.sleep`). Todos pasan.
- ✅ **Decisión de diseño resuelta:** `mark_failed` marca `status='failed'` de inmediato (no hay estado intermedio "reintentando"), pero `get_pending` sigue recogiendo eventos `failed` cuyo backoff ya se cumplió — el "reintento" no es un estado distinto, es una condición de lectura calculada en el momento de consultar (mismo principio que en contabilidad: se registra el hecho cuando ocurre, se deriva el estado cuando se necesita).

**Aprendizajes clave:**
- `?` placeholders previenen SQL injection — nunca concatenar con f-strings
- `UPDATE`/`DELETE` sin `WHERE` corrompe toda la tabla — el error más peligroso en SQL
- `cursor.rowcount` detecta operaciones que no afectaron ninguna fila (fallo silencioso si no se comprueba)
- `retry_count = retry_count + 1` es atómico en SQL — evita condiciones de carrera vs. leer-calcular-escribir en Python
- Fixtures de pytest (`@pytest.fixture` + `tmp_path`) dan una base de datos limpia y aislada por test, evitando contaminación entre ejecuciones — mismo problema que se vio a mano con `test_queue.db` acumulando filas de sesiones previas

---

## 6. Roadmap — lo que falta (en orden)

### Fase D — Backend FastAPI + PostgreSQL/Timescale (✅ CERRADA)
- ✅ Infraestructura: `docker-compose.yml` con `timescale/timescaledb:latest-pg15`, puerto `5433:5432` (evita choque con Supabase existente en `54322`), volumen nombrado `telemetry_data` para persistencia real
- ✅ Schema en `backend/db/schema.sql`: tabla `events` con clave primaria compuesta `(event_id, timestamp)` — obligatorio en hypertables de Timescale, ya que la partición es por la columna de tiempo y Postgres necesita esa columna en la PK para acotar la búsqueda de unicidad a un chunk. Confirmado como hypertable real vía `timescaledb_information.hypertables`
- ✅ Conexión: `backend/db/session.py` con `psycopg2.connect(...)`, conexión simple por llamada (sin pool todavía — mejora futura anotada para cuando se piense en carga real, Fase H)
- ✅ `POST /events/batch` en `backend/main.py`: recibe batch validado por Pydantic (`BatchRequest`), hace UPSERT individual por evento vía `INSERT ... ON CONFLICT (event_id, timestamp) DO NOTHING`, responde con el contrato `{"results": [{"event_id", "status", "error"?}]}` ya fijado desde el lado del `SyncWorker`
- ✅ **Idempotencia end-to-end verificada con evidencia real**: mismo evento enviado 3 veces vía `curl` → 3 respuestas `"status":"synced"`, y `SELECT * FROM events` confirma una sola fila en la tabla. Primera prueba real de la garantía diseñada desde `TelemetryEvent`.
- ✅ `GET /events?device_id=&from_=&to=&limit=&offset=` — query/export con paginación (`limit`/`offset`), tope máximo `MAX_LIMIT=10_000` aplicado silenciosamente vía `min(limit, MAX_LIMIT)` (prioriza usabilidad sobre rechazo estricto; valor de partida a validar con load test real en Fase I). Verificado con curl contra datos reales de la tabla — devuelve eventos ordenados por timestamp con el JSON completo reconstruido, listo para ser consumido por `ml-foundations`
- ⬜ Validación de payload adicional, rate limiting básico
- ✅ Tests de integración en `tests/integration/test_backend.py`, contra Postgres/Timescale real en Docker (no mockeado — a diferencia del SyncWorker, aquí ya se dispone de la infraestructura real que el propio enunciado pide usar para integration tests). Usa `fastapi.testclient.TestClient` (requiere `httpx`) y un fixture `autouse=True` con `TRUNCATE TABLE events` antes y después de cada test para aislar. Cobertura: insert exitoso, idempotencia real (mismo evento 2 veces → 1 sola fila), filtro por `device_id`, respeto del `limit`.

**Bug de test encontrado y corregido**: un test generaba `event_id` a mano con f-string (`f"1111111-...{i}"`) con solo 7 dígitos en el primer bloque en vez de 8 — Postgres rechazaba el INSERT por `invalid input syntax for type uuid`, y el backend correctamente marcaba `rejected` (comportamiento correcto de producción). El bug era 100% del test, no del endpoint. Lección: generar datos de prueba con formato estricto (UUIDs) usando la función real (`uuid4()`), nunca construyéndolos a mano por string.
- ✅ **Pipeline end-to-end real confirmado**: `SimulatedSource` → `LocalQueue` → `SyncWorker` → HTTP real → FastAPI → UPSERT en Postgres/Timescale (Docker), sin mocks ni curl manual. Verificado con `SELECT` mostrando las lecturas simuladas reales persistidas.

**Bug real encontrado y corregido en el primer intento end-to-end:** `TelemetryEvent.timestamp` es `float` (epoch, definido en Milestone 1); la columna Postgres es `TIMESTAMPTZ`. Postgres no interpreta un número epoch crudo como fecha — el INSERT fallaba con `column "timestamp" is of type timestamp with time zone but expression is of type numeric`. El `curl` manual anterior no lo detectó porque el timestamp se escribió a mano como string ISO reconocible por Postgres, ocultando la discrepancia real de contrato entre capas.
**Corrección:** usar `to_timestamp(%s)` en el INSERT en vez de `%s` plano para la columna `timestamp` — Postgres convierte el epoch automáticamente en la misma sentencia.
**Patrón recurrente identificado (tercera vez en el proyecto):** decisiones tomadas en una capa (tipo `float` para timestamp, Milestone 1) sin visibilidad de cómo la consumiría una capa mucho más tardía (Postgres, Fase D) — mismo problema estructural que `last_attempt_at` faltante en `LocalQueue` y que la clave primaria compuesta de la hypertable. Confirma que el enfoque bottom-up seguirá generando este tipo de fricciones puntuales; se resuelven baratas porque se detectan con evidencia real (un INSERT que falla), no por adivinación previa.

**Decisión de diseño tomada:** UPSERT usa `DO NOTHING`, no `DO UPDATE` — un evento con mismo `event_id`+`timestamp` que se reenvía debería ser idéntico al original (el edge nunca genera el mismo UUID con contenido distinto); no hay nada que actualizar, solo confirmar que ya existe.

**Deuda técnica anotada, no resuelta:**
- Insert uno por uno dentro de un bucle (N eventos = N idas y vueltas a Postgres) — aceptable para el volumen de julio, pero un cuello de botella real a escala de producción; requeriría inserts en lote nativos de Postgres
- Credenciales de Postgres en texto plano en `docker-compose.yml` — mover a `.env` no versionado en Fase E

**Aprendizajes clave:**
- `psycopg2` usa `%s` como placeholder (no `?` como `sqlite3`), mismo propósito de prevenir SQL injection
- Requiere cursor explícito (`conn.cursor()`) para ejecutar sobre una conexión — a diferencia de `sqlite3.connect(...).execute(...)` directo
- `conn.rollback()` es obligatorio en el `except`: sin él, una transacción fallida deja la conexión en estado inválido para las siguientes sentencias del mismo bucle
- `psycopg2.extras` es un submódulo que requiere import explícito propio — importar `psycopg2` no lo trae automáticamente
- UPSERT (`INSERT ... ON CONFLICT`) es la pieza que cierra la mitad servidor de la garantía de idempotencia; el edge ya garantizaba unicidad local, el backend ahora la garantiza también en persistencia final

### Fase E — Seguridad (🔶 en progreso)

**✅ Secrets fuera del repo (deuda de Fase D saldada):**
- Credenciales de Postgres movidas de `docker-compose.yml` (texto plano) a `.env` (no versionado, añadido a `.gitignore` ANTES de que el archivo tocara git — orden crítico, de lo contrario el secreto queda en el historial de commits igualmente)
- `docker-compose.yml` ahora usa `${POSTGRES_USER}` etc. — solo referencias, sin secretos, seguro de versionar
- `backend/db/session.py` lee configuración vía `python-dotenv` (`load_dotenv()` + `os.getenv(...)`)
- `.env.example` versionado como plantilla sin valores reales — necesario para que el README de "<10 min" funcione en una máquina nueva

**✅ API keys por device:**
- Tabla `devices` (`device_id` como PK, `api_key UNIQUE`) en `backend/db/schema.sql`
- `backend/auth.py` — `validar_api_key(api_key) -> device_id | None`, aislado de `main.py` porque autenticación es una responsabilidad transversal (cualquier endpoint futuro podría necesitarla), no propia de un solo endpoint
- `POST /events/batch` exige header `X-Api-Key` vía `Header(...)` de FastAPI; valida UNA sola vez por petición (no por evento) — la identidad es propiedad de la conexión completa, no de cada dato individual dentro del batch, a diferencia de la granularidad de `mark_synced`/`mark_failed` que sí opera evento por evento
- Verificado en sus tres estados: sin header → `422` (FastAPI, campo obligatorio faltante); header con clave incorrecta → `401` con mensaje propio; clave correcta → `200`, procesa el batch normalmente
**✅ SyncWorker actualizado para enviar API key:**
- `SyncWorker.__init__` ahora exige `api_key: str` como parámetro **obligatorio** (decisión consciente: mejor fallar en construcción que permitir un worker "mudo" sin credenciales operando en silencio)
- `_enviar_batch` incluye `headers={"X-Api-Key": self.api_key}` en el POST
- Los 4 tests existentes de `test_sync_worker.py` actualizados con el nuevo argumento obligatorio
- Test nuevo: `test_sync_once_marca_failed_si_api_key_invalida` (mock con `status_code=401`) — pasa sin modificar `sync_once()`, porque la rama `else` (cualquier `status_code != 200`) ya trataba genéricamente cualquier fallo de servidor

**Mejora de diseño anotada, no resuelta:** `sync_once()` no distingue errores 4xx (cliente — ej. API key inválida, nunca se arregla solo con reintentar) de errores 5xx (servidor — reintentar sí tiene sentido, puede recuperarse). Hoy ambos se tratan igual: `failed` + backoff exponencial, lo que reintentaría indefinidamente un fallo de autenticación que nunca se resolverá esperando. Mejora futura legítima, no bloqueante para julio.
**⬜ TLS** — HTTPS entre edge y backend; en desarrollo local se documentará como certificado autofirmado o nota de "se activaría así en producción"
**✅ Límites de payload en POST:**
- `BatchRequest` con `@field_validator` (`MAX_BATCH_SIZE = 500`) rechaza batches excesivos con `ValueError` → Pydantic lo convierte en `422`
- **Hallazgo real durante la prueba**: el comportamiento por defecto de FastAPI ante un error de validación (`RequestValidationError`) devuelve el **input completo** dentro del mensaje de error — probado con un batch de 600 eventos, la respuesta reflejaba los 600 eventos enteros de vuelta. Esto anula el propósito del límite (desperdicia ancho de banda, y en general no conviene reflejar datos de payload en un mensaje de error)
- **Corrección**: manejador de errores personalizado (`@app.exception_handler(RequestValidationError)`) que descarta el campo `"input"` y devuelve solo `loc` y `msg` — verificado con el mismo batch de 600, respuesta ahora corta y sin eco de datos
**✅ Rate limiting básico:**
- Librería `slowapi`, límite `60/minute` en `POST /events/batch`
- `key_func` personalizado: limita por **API key** (`X-Api-Key`), no por IP — decisión consciente, ya que varios dispositivos podrían compartir IP (NAT doméstico/corporativo) o un mismo dispositivo cambiar de IP (4G); la API key identifica al dispositivo con precisión que la IP no garantiza. Cae a IP solo como fallback defensivo si el header faltara
- `429 Too Many Requests` con manejador de excepción propio (`RateLimitExceeded`), distinto del `401` de autenticación fallida
- Verificado con 65 peticiones consecutivas: las primeras 60 responden `200`, desde la 61ª en adelante `429` — corte exacto en el límite configurado
**✅ Audit log:**
- Tabla `audit_log` en `backend/db/schema.sql`: `id SERIAL PRIMARY KEY` (autoincremental, a diferencia de `event_id`/`device_id` que son claves naturales), `device_id` nullable a propósito (un intento con API key inexistente no tiene device_id que registrar todavía), `action`, `result`, `detail`, `created_at`
- `backend/audit.py` — `registrar_auditoria(device_id, action, result, detail)`, aislado como responsabilidad transversal (mismo patrón que `auth.py`)
- **Decisión de diseño clave, corregida durante el diseño**: un audit log registra TODO — éxitos incluidos, no solo fallos. Razonamiento inicial equivocado del usuario ("solo audito lo que sale mal") corregido con el caso de uso real: si una API key es robada, se necesita rastrear qué se aceptó con ella mientras estuvo comprometida, no solo cuántas veces falló
- Tres puntos de auditoría integrados en `POST /events/batch`: `rejected_auth` (API key inválida, dentro del cuerpo del endpoint), `accepted` (batch procesado, con `device_id` real y conteo de eventos), `rejected_rate_limit` (dentro del manejador de `RateLimitExceeded` — sin `device_id` porque el rate limit se evalúa antes de la autenticación, solo se registra la API key cruda en `detail`)
- Verificado con script de 3 escenarios + consulta `SELECT` directa en `psql`: los tres tipos de resultado aparecen correctamente en la tabla

---

**Fase E — Seguridad: CERRADA** (secrets, API keys, límites de payload, rate limiting, audit log). TLS queda documentado como pendiente de producción, no implementado con certificados reales — decisión consciente para el alcance de julio.

---

### Fase F — Observabilidad (parcialmente preparado en schema)
- Ya disponible en schema: `created_at`, `synced_at`, `retry_count` (base para latencia y retry rate)
- Falta: cálculo real de ingestion latency p50/p95, queue depth, retry rate, duplicados, gaps, samples/s, health por dispositivo
- Falta: exponer métricas (endpoint `/metrics` o dashboard mínimo)

### Fase G — Failure tests (⬜ no iniciado — la demo central del proyecto)
- Red caída, backend 500, proceso edge reiniciado, lote duplicado, timestamp inválido, DB lenta, disco casi lleno
- Grabar demo de recuperación sin pérdida de datos

### Fase H — Tests de integración y CI (⬜ no iniciado)
- Integration tests con Postgres real en Docker
- Property tests de serialización/idempotencia (más allá de unitarios)
- Pipeline CI

### Fase I — Entregables finales (🔶 en progreso)
- ✅ **README** — `README.md` en la raíz, setup completo en pasos numerados (venv, Docker, schema, backend, demo edge, tests). Nota de troubleshooting personal (conflicto Conda/venv) deliberadamente excluida — pertenece al PRD, no a documentación que describe el sistema para cualquier lector
- ✅ **Architecture diagram** — `docs/architecture.svg` + `docs/architecture.md`. Diagrama de flujo completo (SimulatedSource → LocalQueue → SyncWorker → FastAPI → Postgres/Timescale → ml-foundations), tabla de garantías del sistema, enlace a ADRs y a deuda técnica documentada
- ✅ **ADRs** — `docs/adrs/`, 5 documentos, cada uno con contexto/decisión/alternativas/consecuencias **más una sección de aprendizaje real** extraída de correcciones de razonamiento ocurridas durante el desarrollo (no genérica):
  - `001-sqlite-cola-local.md`
  - `002-postgres-timescale-backend.md` — incluye el aprendizaje de la clave primaria compuesta obligatoria en hypertables
  - `003-at-least-once-idempotencia.md` — incluye la distinción real event_id vs sequence_number, y la decisión razonada de no implementar el estado `sending`
  - `004-rest-transporte.md` — incluye la confusión real entre granularidad de batch (por evento) y granularidad de autenticación (por petición completa)
  - `005-backoff-exponencial-persistido.md` — incluye la analogía de contabilidad propuesta por el propio usuario (registrar el hecho al ocurrir, derivar el estado al leer)
- ⬜ Load test — pendiente
- ⬜ Runbook — pendiente

### Fase J — Dashboard mínimo (⬜ no iniciado)

---

---

### ✅ Milestone 4 — `SyncWorker` (CERRADO)
**Ubicación:** `edge/sync/sync_worker.py`

**Diseño:**
- `SyncWorker(queue, backend_url, batch_size=50)` — recibe `queue` inyectada (no la crea), permite testear con cola temporal sin depender de infraestructura real
- Usa `requests` (ya conocida por el usuario) para el `POST /events/batch`
- Batch sync real: un solo POST con lista de eventos, no una petición por evento
- Contrato de respuesta del backend fijado desde el cliente (antes de construir el backend en Fase D):
```json
{
  "results": [
    {"event_id": "uuid", "status": "synced"},
    {"event_id": "uuid", "status": "rejected", "error": "motivo"}
  ]
}
```

**Métodos:**
- `_construir_payload(eventos)` — usa `model_dump(mode="json")` (no `model_dump_json()`) para obtener dicts serializables anidables en la estructura del batch
- `_enviar_batch(payload)` — `requests.post(..., json=payload, timeout=10)`. El `timeout` es obligatorio: sin él, un backend colgado congela el worker indefinidamente
- `_procesar_respuesta(response)` — itera `results` y llama `mark_synced`/`mark_failed` por `event_id` individual — la granularidad vive **dentro** de una respuesta 200, no en el código HTTP
- `sync_once()` — orquesta el ciclo completo, con tres ramas de fallo diferenciadas:
  1. `RequestException` (timeout, conexión rechazada) → todos los eventos del batch a `failed` uniformemente — no hubo respuesta que interpretar, no hay granularidad posible
  2. `status_code != 200` → mismo tratamiento — el servidor rechazó el batch completo antes de individualizar nada
  3. `status_code == 200` → aplica `_procesar_respuesta`, granularidad real evento por evento

**Tests formales en `tests/unit/test_sync_worker.py`** (mocking con `unittest.mock.patch`, sin red real):
- ✅ Respuesta 200 con resultado mixto (1 synced, 1 rejected) → cola queda sin pendientes inmediatos
- ✅ Fallo de red (`side_effect=Timeout`) → todos los eventos quedan explícitamente `status='failed'` en SQLite (verificado con query directa, no solo `get_pending`, para evitar falso positivo)
- ✅ Backend responde 500 → evento queda `failed`
- ✅ Cola vacía → `requests.post` nunca se llama (`mock_post.assert_not_called()`)

**Aprendizajes clave:**
- Mocking (`patch` + `MagicMock`) aísla la lógica propia (interpretación de respuesta) de dependencias externas (red, servidor real) — más rápido, reproducible, no requiere infraestructura
- `return_value` simula qué devuelve una llamada; `side_effect` simula que una llamada lanza una excepción
- Un `assert` que pasa no siempre prueba lo que se cree — verificar el estado real en SQLite evitó un falso positivo donde "0 pendientes" podría significar tanto "todo sincronizado" como "todo fallido con backoff pendiente"

---

Al diseñar `LocalQueue` antes de conocer al Sync Worker, se cerró el schema sin el campo `last_attempt_at` — necesario después para calcular backoff. Hubo que volver atrás, modificar el schema y actualizar tests ya "cerrados".

**Patrón identificado:** diseñar un módulo aislado sin conocer a su consumidor real produce interfaces incompletas. Es un riesgo estructural del enfoque bottom-up (`TelemetryEvent` → `SensorSource` → `LocalQueue` → Sync Worker), donde cada capa se diseña antes de que exista la siguiente.

**Mitigación adoptada para el resto del proyecto:**
- Antes de cerrar un milestone, preguntarse explícitamente: "¿quién va a consumir esto, y qué le voy a pedir que sepa hacer?"
- Tratar cada milestone "cerrado" como cerrado-para-lo-que-sabíamos-entonces, no cerrado-para-siempre — es normal y sano volver atrás
- Al volver a un módulo cerrado, primera pregunta: "¿qué tests viejos ya no reflejan la realidad?"

**Alternativa considerada y descartada:** diseñar todo el sistema top-down antes de escribir código. Se descarta porque hasta no construir algo real no se sabe qué preguntas hacerle al diseño — el riesgo de rediseño existe en ambos enfoques; bottom-up con retrospectivas honestas es más lento pero más realista.

---

### Fase F — Observabilidad (🔶 en progreso)

**Aclaración conceptual importante:** observability (esta fase) ≠ product analytics (Mixpanel, Amplitude, Google Analytics — comportamiento de usuario en una web/app). Observability responde preguntas de salud técnica del sistema ("¿cuánto tarda un evento en confirmarse?", "¿está la cola creciendo?"); product analytics responde preguntas de negocio/producto ("¿cuánto tiempo pasa un usuario en esta página?"). Decisión tomada: no montar Prometheus/Grafana para julio (anotado como aprendizaje futuro) — las 6 métricas del enunciado se calculan con SQL directo sobre `events` y se exponen en un endpoint propio, sin infraestructura adicional.

**✅ Cambio en cascada: `EventoPendiente` (nueva estructura, no toca `TelemetryEvent`)**
- Problema identificado: para calcular retry rate en el backend (útil para saber si refleja problemas de conectividad edge↔backend, no solo del lado servidor), el backend necesitaba el `retry_count` — pero ese dato es metadata de `LocalQueue`, no pertenece al contrato inmutable de `TelemetryEvent` (mismo principio fijado en Milestone 1)
- Solución: `edge/queue/models.py` — `EventoPendiente` (`@dataclass` con `evento: TelemetryEvent` y `retry_count: int`), un wrapper que combina evento + metadata de cola sin contaminar el contrato de datos
- `LocalQueue.get_pending()` ahora devuelve `list[EventoPendiente]` en vez de `list[TelemetryEvent]` directamente
- `SyncWorker._construir_payload` desempaqueta `.evento` y `.retry_count`, añade `retry_count_al_llegar` al JSON de cada evento
- Backend: columna nueva `retry_count_al_llegar INTEGER NOT NULL DEFAULT 0` (vía `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`), añadida al INSERT con `evento.get("retry_count_al_llegar", 0)` para no romper compatibilidad si un cliente no manda el campo
- **Efecto en cascada, mismo patrón recurrente del proyecto**: `sync_once()` accedía a `evento.event_id` directamente; con el wrapper pasa a ser `pendiente.evento.event_id` (variable de iteración renombrada de `evento` a `pendiente`). Tests de `test_local_queue.py` y `test_sync_worker.py` actualizados — 14/14 pasan tras la corrección

**Métricas del enunciado — diseño:**
- **Queue depth** (edge): `LocalQueue.contar_pendientes()` — `SELECT COUNT(*) FROM events WHERE status IN ('pending', 'failed')`
- **Ingestion latency p50/p95** (backend, SQL sobre `events`): `percentile_cont(0.5/0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (received_at - timestamp)))`
- **Retry rate** (backend): `COUNT(*) FILTER (WHERE retry_count_al_llegar > 0)::float / COUNT(*)`
**✅ Duplicates:**
- `INSERT ... ON CONFLICT DO NOTHING RETURNING event_id` — Postgres devuelve el `event_id` si insertó de verdad, `None` si el conflicto lo bloqueó (`cursor.fetchone() is None` detecta el caso)
- Contrato de respuesta ampliado con un tercer estado: `"duplicate"` (antes solo `"synced"`/`"rejected"`) — persistido en `audit_log` (`result="duplicate"`) para que la métrica sea consultable históricamente, no solo devuelta en una respuesta efímera
- **Efecto en cascada, otra vez el mismo patrón**: `SyncWorker._procesar_respuesta` no sabía interpretar `"duplicate"` y caía en el `else`, marcando erróneamente como `failed` un evento que en realidad ya estaba sincronizado. Corregido: `"duplicate"` se trata igual que `"synced"` — desde el edge, ambos significan "el backend ya lo tiene, sacar de la cola"; la distinción solo le importa al backend para sus propias métricas
- Test nuevo `test_sync_once_marca_synced_si_backend_dice_duplicate` — verifica que el evento sale de pendientes también en este caso

**✅ Gaps por dispositivo:**
- Usa `LAG()` (window function) con `PARTITION BY device_id ORDER BY sequence_number` para comparar cada `sequence_number` con el anterior del mismo dispositivo; salto > 1 indica hueco
- Subquery necesaria porque Postgres no permite filtrar (`WHERE`) directamente sobre el resultado de una función de ventana en la misma query donde se calculó
- **Matiz de interpretación importante, no resuelto en código pero documentado**: un gap detectado puede ser transitorio (evento aún en camino desde la cola local del edge) o permanente (pérdida real). La métrica cruda no distingue ambos casos — se trata como señal de alerta a vigilar, no como confirmación de pérdida. Mejora futura anotada: diferenciar por antigüedad del gap (`created_at`), no bloqueante para julio

**✅ Samples/s:** `COUNT(*)::float / 60` sobre eventos con `received_at > now() - INTERVAL '1 minute'`

**✅ Health por dispositivo:** `MAX(received_at)` por `device_id` + `CASE WHEN ... > now() - INTERVAL '5 minutes' THEN 'healthy' ELSE 'stale'` — umbral de 5 minutos fijado como razonable para el caso de uso actual (SimulatedSource mandando con frecuencia)

**✅ Endpoint `GET /metrics` completo**, integrando las 6 métricas en un solo JSON. Protección `NULLIF(COUNT(*), 0)` para evitar división por cero en retry_rate si la tabla estuviera vacía.

**Verificado con datos reales end-to-end** (10 eventos de `SimulatedSource` → `LocalQueue` → `SyncWorker` → backend real): latencia p50/p95 ~0.12s, retry_rate 0.0, duplicates 0, gaps vacío (sin huecos), samples/s 0.166, `rover-01` marcado `healthy` con timestamp de último evento.

**Deuda técnica identificada en las métricas, anotada, no resuelta:**
1. **Sin desglose por dispositivo** en la mayoría de métricas (`p50/p95`, `retry_rate`, `duplicates_total` son globales) — solo `device_health` tiene esa granularidad. Inconsistente con el propio enunciado y oculta problemas de un dispositivo específico detrás de un promedio global sano
2. **Sin caché/pre-agregación** — las 6 queries se recalculan en cada petición a `/metrics`; a escala (millones de filas), especialmente `gaps` con `LAG()` sobre toda la tabla, se vuelve costoso. Timescale ofrece *continuous aggregates* nativos que no se están aprovechando
3. **`GET /metrics` sin autenticación** — inconsistente con el resto del backend, que sí exige API key y rate limiting en `/events/batch`. Expone información operacional (retry rate, qué dispositivos están activos) sin protección
4. **Umbral de "healthy" (5 min) fijo y arbitrario en código** — no configurable por dispositivo; un device con reporte legítimamente más espaciado (ej. para ahorrar batería) aparecería como `stale` incorrectamente
5. **Sin histórico de métricas** — solo snapshot del momento actual, no se puede responder "¿cómo estaba la latencia hace una hora?" sin persistir series temporales de la métrica en sí

**Fase F — Observabilidad: CERRADA** (con deuda técnica documentada arriba).

---

### Fase G — Failure tests + demo de recuperación (🔶 en progreso — la pieza más evaluada del enunciado)

**Panorama de los 7 escenarios exigidos:**
1. Red caída — ✅ cubierto (mock en `test_sync_worker.py`); falta demo real con backend apagado de verdad
2. Backend responde 500 — ✅ cubierto (mock); falta demo real
3. Proceso edge reiniciado — ✅ cubierto con test formal (ver abajo)
4. Lote duplicado — ✅ ya demostrado repetidamente (curl manual + `test_post_batch_es_idempotente`)
5. Timestamp inválido — ✅ cubierto con test formal (ver abajo)
6. DB lenta — ✅ cubierto con test formal (ver abajo) — reveló y corrigió un hueco real de producción
7. Disco casi lleno — ⬜ pendiente (hueco de diseño ya anotado desde Milestone 3: SQLite no tiene política si el disco se llena)

**Archivo nuevo:** `tests/integration/test_failure_scenarios.py` — independiente de `test_local_queue.py`/`test_sync_worker.py`, dedicado exclusivamente a escenarios de fallo explícitos de esta fase.

**✅ Test: `test_recuperacion_tras_crash_simulado`**
- Simula "proceso 1" (encola 5 eventos, nunca sincroniza, `del` explícito del objeto) seguido de "proceso 2" (instancia nueva de `LocalQueue` sobre el mismo archivo SQLite)
- Confirma 5 eventos recuperados intactos — demuestra con evidencia formal la garantía central del proyecto: persistencia antes del ACK sobrevive un crash real entre procesos independientes
- Previamente demostrado también manualmente con dos scripts separados ejecutados en dos invocaciones de `python3` distintas (prueba más "real" que el test, que simula el crash dentro de un mismo proceso pytest)

**✅ Test: `test_timestamp_invalido_no_tumba_el_resto_del_batch`**
- Batch con un evento de `timestamp` corrupto (string no parseable) junto a un evento válido, contra el backend real (`TestClient` + Postgres real, sin mocks)
- Confirma: el endpoint no explota (`200`), el evento corrupto se marca `rejected` individualmente, el evento válido se marca `synced` y persiste, la tabla `events` termina con exactamente 1 fila (el corrupto nunca llegó a insertarse)
- Verifica que la granularidad por evento (diseñada desde el principio del proyecto) se sostiene ante datos malformados reales, no solo simulados con mocks

**✅ Test: DB lenta — `test_query_lenta_es_cancelada_por_statement_timeout`**
- Usa `pg_sleep()` nativo de Postgres dentro del test (no modifica el código de producción con sleeps a mano) para forzar una demora real y controlada
- **Hallazgo real, no solo simulado**: `get_connection()` no tenía ningún timeout configurado — una query lenta se esperaría indefinidamente, sin límite, del lado del cliente
- **Corrección aplicada**: `psycopg2.connect(**DB_CONFIG, options="-c statement_timeout=5000")` — Postgres cancela él mismo cualquier query que exceda 5 segundos, en vez de dejar que el cliente espere para siempre
- Test verifica ambos estados: la demora es real (`pg_sleep(3)` tarda de verdad ≥3s) y que excedido el timeout (`pg_sleep(10)` > 5s configurados) Postgres cancela la query con una excepción controlada, no un colgado indefinido

**✅ Test: Disco casi lleno — `test_disco_lleno_al_encolar_no_pierde_estado_previo`**
- No se puede llenar el disco real de forma segura para probarlo — se simula mockeando `sqlite3.connect` directamente (la función de librería estándar, no un método propio) con `side_effect=sqlite3.OperationalError("database or disk is full")`
- Confirma: un evento encolado exitosamente **antes** del fallo simulado permanece intacto y recuperable después — el diseño de `LocalQueue` (cada método abre/cierra su propia conexión con `commit()` independiente) ya es robusto ante este escenario sin cambios adicionales necesarios

---

**✅ Demo real de recuperación tras red caída — completada, con evidencia limpia:**
- Script `demo_red_caida.py`: encola 3 eventos, intenta `sync_once()` con uvicorn apagado deliberadamente (no mock), reactiva uvicorn manualmente, reintenta `sync_once()`
- **Lección de proceso repetida**: la primera ejecución mezcló datos de una corrida anterior (archivo `.db` no borrado) — mismo error recurrente de "limpiar estado antes de una demo repetible" ya visto varias veces en el proyecto. Repetido limpio (`rm` del `.db` antes de ejecutar) para evidencia clara
- Resultado limpio: los 3 eventos quedan `failed` con backend apagado (error de conexión rechazada capturado explícitamente en `last_error`), y tras reactivar uvicorn, los 3 llegan correctamente a Postgres (tabla pasa de 7 a 10 filas, confirmado con `SELECT`)
- Esta disciplina de "estado inicial limpio antes de demo" queda anotada como paso explícito a documentar en el runbook (Fase I)

**Fase G — Failure tests + demo: CERRADA COMPLETAMENTE.** Los 7 escenarios cubiertos con tests formales, y la demo de recuperación real (backend apagado/reactivado) ejecutada con evidencia limpia — el entregable de "demo de caída de red" del enunciado queda satisfecho.

---

---
- ⬜ Envolver todo en un endpoint `GET /metrics`

---

## 10. Preguntas de entrevista que este proyecto debe poder defender

- ¿Por qué SQLite (edge) y por qué Postgres/Timescale (backend)?
- ¿Qué semántica de entrega implementaste y por qué no exactly-once?
- ¿Cómo garantizas idempotencia? ¿Por qué UUID y no timestamp?
- ¿Por qué `sequence_number` no sirve como orden global de la cola?
- ¿Qué pasa si el proceso edge muere a mitad de sync? ¿Se duplica el evento? ¿Cómo lo resuelves?
- ¿Cómo manejarías backpressure con 10.000 devices?
- ¿Cómo evolucionarías el schema sin romper eventos ya guardados? (pista: `schema_version`)
- ¿Por qué separaste el repo de ML del de la plataforma?
- ¿Cómo implementaste backoff exponencial sin perder el progreso si el proceso muere a mitad de los reintentos? (pista: `retry_count` y `last_attempt_at` persistidos en SQLite, no contados en memoria)

---

## 11. Principios de trabajo acordados (para mantener en todo el proyecto)

- Contract-first: definir el dato antes de construir el pipeline
- Un archivo, una responsabilidad (separación estricta shared/edge/backend)
- Fallar rápido y ruidoso, nunca en silencio
- Cada milestone cierra con tests formales de pytest antes de avanzar
- Toda decisión de diseño se razona con trade-offs explícitos, no por defecto
- El usuario razona primero; Claude explica el porqué antes de dar código
