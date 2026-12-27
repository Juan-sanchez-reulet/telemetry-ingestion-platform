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

Edit `.env` with your own values if you want (the example values work as-is for local development).

### 5. Start the infrastructure (Postgres + TimescaleDB)

```bash
docker compose up -d
```

Check that the container is running:

```bash
docker ps
```

You should see `telemetry_db` with status `Up`.

### 6. Create the database schema

```bash
docker exec -i telemetry_db psql -U telemetry_user -d telemetry < backend/db/schema.sql
```

### 7. Register a test device

API keys are never stored in plain text — only their SHA-256 hash. Compute the hash first, then insert it:

```bash
python3 -c "import hashlib; print(hashlib.sha256(b'test-secret-key').hexdigest())"
```

```bash
docker exec -it telemetry_db psql -U telemetry_user -d telemetry -c \
  "INSERT INTO devices (device_id, api_key_hash) VALUES ('rover-01', '<hash-from-the-command-above>');"
```

The device authenticates by sending the original plain-text key (`test-secret-key`) in the `X-Api-Key` header — only the server-side storage is hashed.

### 8. Start the backend

```bash
uvicorn backend.main:app --reload --port 8001
```

Check that it responds (`/metrics` requires a valid `X-Api-Key` from a registered device):

```bash
curl -H "X-Api-Key: test-secret-key" http://localhost:8001/metrics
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

worker = SyncWorker(queue=queue, backend_url='http://localhost:8001', api_key='test-secret-key')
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
| `/events` | GET | Query/export by device and time range |
| `/metrics` | GET | Observability metrics (latency, retry rate, gaps, etc.) — requires `X-Api-Key` |

## System guarantees

| Guarantee | Mechanism |
|---|---|
| No event is lost on an edge process crash | SQLite persists before any sync attempt; verified by `test_recuperacion_tras_crash_simulado` |
| Resending an event does not duplicate it on the backend | `(event_id, timestamp)` key + `ON CONFLICT DO NOTHING`; relies on the timestamp not changing between retries |
| Lost events are detectable | Per-device `sequence_number` + gap metric (`LAG()` in Postgres) |
| Retries never overwhelm the network or backend | Persisted exponential backoff, capped at 1 hour, not held in memory |
| One invalid event never blocks the rest of its batch | Validated against `TelemetryEvent` before the transaction; the others are stored in a single commit |
| A permanent failure (bad API key, malformed batch, invalid event) is never retried forever | `SyncWorker` marks it `permanently_failed` instead of retrying with backoff |
| Database overload is bounded and visible | Fixed connection pool per instance; if none is free within 500 ms the API returns `503` and the edge retries with backoff and jitter |
| Only authorized devices can write | Per-device API key, hashed at rest (SHA-256), validated before touching the DB |
| The system can't be overwhelmed by abuse | Rate limiting (60/min per API key) + batch size limit (500 events) |
| Full access traceability | Audit log: successes, auth rejections, rate-limit rejections (never logs raw API keys) |

## Known technical debt

- `/metrics` reuses per-device auth (any valid device sees global metrics) — there's no separate admin role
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
