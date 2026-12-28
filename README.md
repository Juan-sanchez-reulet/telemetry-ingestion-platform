# Physical Systems Telemetry Platform

[![Tests](https://github.com/Juan-sanchez-reulet/telemetry-ingestion-platform/actions/workflows/tests.yml/badge.svg)](https://github.com/Juan-sanchez-reulet/telemetry-ingestion-platform/actions/workflows/tests.yml)

An edge-to-cloud telemetry platform: captures physical signals, survives network disconnections, syncs events with at-least-once + idempotency guarantees, and supports reproducible replay.

## Highlights

- **At-least-once delivery with idempotency**: the edge retries aggressively on any doubt; the backend absorbs duplicates with `event_id` UUID + `ON CONFLICT DO NOTHING`. Exactly-once is explicitly rejected as a goal — see [ADR 003](docs/adrs/003-at-least-once-indempotencia.md) for why.
- **Crash-safe local queue**: events are persisted to SQLite *before* any sync attempt. Killing the edge process mid-flight loses nothing — verified by `test_recuperacion_tras_crash_simulado`.
- **Exponential backoff with no in-memory state**: retry counters live in SQLite, not in a Python loop, so a crash mid-retry never resets progress. Capped at 1 hour; permanent failures (invalid API key, malformed batch) short-circuit instead of retrying forever. See [ADR 005](docs/adrs/005-backoff-exponencial-calculado.md).
- **Full test pyramid**: unit, integration, property-based (Hypothesis), explicit failure-injection tests (simulated crash, full disk, slow queries), and a Locust load test.
- **Documented trade-offs, not just code**: every architectural decision has an [ADR](docs/adrs/) with alternatives considered and real mistakes made along the way.

## Prerequisites

- Python 3.12+
- Docker Desktop (running)
- `git`

## Full setup (target: <10 minutes)

### 1. Clone the repository

```bash
git clone <repo-url>
cd physical-systems-platform
```

### 2. Create and activate the virtual environment

```bash
python3 -m venv .venv
source .venv/bin/activate   # Mac/Linux
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure environment variables

```bash
cp .env.example .env
```

Edit `.env` with your own values if you want (the example values work as-is for local development, but change the passwords anywhere else).

### 5. Start the infrastructure (Postgres + TimescaleDB)

```bash
docker compose up -d
```

Check that the container is running:

```bash
docker ps
```

You should see `telemetry_db` with status `Up`.

### 6. Prepare the database

Creates or migrates the tables, the row-level security policies and the unprivileged role used by the API:

```bash
python -m backend.admin preparar
```

### 7. Register a test device

Prints a new API key once. Only its SHA-256 hash is stored, so keep it:

```bash
python -m backend.admin alta-dispositivo rover-01
```

To read data from every device, register an operator instead (read-only): `python -m backend.admin alta-operador <name>`. Running either command again rotates the key.

### 8. Start the backend

```bash
uvicorn backend.main:app --reload --port 8001
```

Check that it responds (`/metrics` requires a valid `X-Api-Key` from a registered device):

```bash
curl -H "X-Api-Key: <device-key>" http://localhost:8001/metrics
```

### 9. Run the edge pipeline (optional, end-to-end demo)

In another terminal, with the same venv active:

```bash
python3 -c "
from edge.queue.local_queue import LocalQueue
from edge.sources.simulated import SimulatedSource
from edge.sync.sync_worker import SyncWorker

queue = LocalQueue(db_path='demo.db')
source = SimulatedSource(device_id='rover-01')
for _ in range(5):
    queue.enqueue(source.read())

worker = SyncWorker(queue=queue, backend_url='http://localhost:8001', api_key='<device-key>')
worker.sync_once()
print('Pending after sync:', len(queue.get_pending(limit=10)))
"
```

It should print `Pending after sync: 0`.

## Running the tests

```bash
# Unit tests (edge, no external dependencies)
pytest tests/unit/ -v

# Integration tests (require Postgres running, steps 5-6 already done)
pytest tests/integration/ -v

# Property-based tests (randomized case generation)
pytest tests/property/ -v

# Everything together
pytest tests/ -v
```

## Benchmark

Measures ingestion capacity and checks what was acknowledged against what was stored. Use a separate database:

```bash
pip install psutil
python benchmarks/bench_ingesta.py --codigo current=.
```

Pass `--codigo` twice to compare two versions under the same load. Results are in `benchmarks/resultados/`.

## Project structure

```
physical-systems-platform/
├── shared/          # Data contract (TelemetryEvent)
├── edge/            # Collector, durable local queue, sync worker
├── backend/         # FastAPI + PostgreSQL/TimescaleDB
├── benchmarks/      # Ingestion benchmark and recorded results
├── tests/           # unit / integration / property / load
└── docs/            # Architecture diagram, ADRs, runbook
```

## Main endpoints

| Endpoint | Method | Description |
|---|---|---|
| `/events/batch` | POST | Event ingestion (requires `X-Api-Key` header) |
| `/events` | GET | Query/export by device and time range — a device key reads only its own data, an operator key reads any device |
| `/metrics` | GET | Observability metrics (latency, retry rate, gaps, etc.) — scoped to the device, or global for an operator |

## System guarantees

| Guarantee | Mechanism |
|---|---|
| No event is lost on an edge process crash | SQLite persists before any sync attempt; verified by `test_recuperacion_tras_crash_simulado` |
| Resending an event does not duplicate it on the backend | Unique `(device_id, event_id)` in its own table, written in the same transaction as the event |
| An event ID cannot stand for two different events | Content hash: same content is a `duplicate`, different content is `rejected` |
| Lost events are detectable | Per-device `sequence_number` + gap metric (`LAG()` in Postgres) |
| Retries never overwhelm the network or backend | Persisted exponential backoff, capped at 1 hour, not held in memory |
| One invalid event never blocks the rest of its batch | Validated against `TelemetryEvent` before the transaction; the others are stored in a single commit |
| A permanent failure (bad API key, malformed batch, invalid event) is never retried forever | `SyncWorker` marks it `permanently_failed` instead of retrying with backoff |
| Database overload is bounded and visible | Fixed connection pool per instance; if none is free within 500 ms the API returns `503` and the edge retries with backoff and jitter |
| A device can only write and read its own data | Identity comes from the API key (stored as a SHA-256 hash) and Postgres row-level security enforces it, even if a query forgets its `WHERE` |
| The system can't be overwhelmed by abuse | Rate limiting (60/min per API key) + batch size limit (500 events) |
| Full access traceability | Audit log: successes, auth rejections, rate-limit rejections (never logs raw API keys) |

## Known technical debt

- `event_ids` grows without limit: the retention policy is studied in ADR 007 but not automated
- Metrics have no per-device breakdown (except health) and no pre-aggregation (Timescale continuous aggregates not used yet)
- TLS is documented but not implemented with real certificates
- SQLite has no explicit policy for a full disk beyond failing with a controlled exception

See [`docs/architecture.md`](docs/architecture.md) and the [PRD](PRD_physical_systems_telemetry_platform.md) for full detail.

## Additional documentation

- [`docs/architecture.md`](docs/architecture.md) — diagram and architecture decisions
- [`docs/adrs/`](docs/adrs/) — Architecture Decision Records
- [`docs/runbook.md`](docs/runbook.md) — operational incident-response procedures
- [`PRD_physical_systems_telemetry_platform.md`](PRD_physical_systems_telemetry_platform.md) — full decision history and project status

## Shutting everything down

```bash
docker compose down
```

(the `telemetry_data` volume persists data; use `docker compose down -v` if you want to delete it too)
