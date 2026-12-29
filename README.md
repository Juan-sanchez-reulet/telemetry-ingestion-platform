# ATLAS: Real-Time Telemetry & Simulation Intelligence Platform

[![Tests](https://github.com/Juan-sanchez-reulet/telemetry-ingestion-platform/actions/workflows/tests.yml/badge.svg)](https://github.com/Juan-sanchez-reulet/telemetry-ingestion-platform/actions/workflows/tests.yml)

An edge-to-cloud telemetry platform that compares what a real car measured with what a simulation expected. It survives network and process failures without losing accepted events, corrects clock differences between sources and warns about anomalies.

**Short report (Spanish): [architecture, results and limitations](docs/informe.md)**

## Highlights

- **At-least-once delivery with idempotency**: the edge retries aggressively on any doubt; the backend absorbs duplicates with `event_id` UUID + `ON CONFLICT DO NOTHING`. Redpanda sits between the API and Postgres, so spikes and database outages do not reach the devices ([ADR 008](docs/adrs/008-redpanda-y-contrapresion.md)). Exactly-once is explicitly rejected as a goal — see [ADR 003](docs/adrs/003-at-least-once-indempotencia.md) for why.
- **Crash-safe local queue**: events are persisted to SQLite *before* any sync attempt. Killing the edge process mid-flight loses nothing — verified by `test_recuperacion_tras_crash_simulado`.
- **Exponential backoff with no in-memory state**: retry counters live in SQLite, not in a Python loop, so a crash mid-retry never resets progress. Capped at 1 hour; malformed batches short-circuit instead of retrying forever, and an invalid API key pauses sending without discarding anything. See [ADR 005](docs/adrs/005-backoff-exponencial-calculado.md).
- **Full test pyramid**: unit, integration, property-based (Hypothesis), explicit failure-injection tests (simulated crash, full disk, slow queries), and a Locust load test (`pip install locust` to run it).
- **Real car vs. simulated car**: replays 18.9 hours of real driving data next to a simple vehicle model, corrects clock errors without hiding the car's own response time, and measures how far they differ ([ADR 009](docs/adrs/009-coche-real-y-simulado.md)). Warns about low tyres, wrong clocks, slow response and missing data, and shows it all in a panel ([ADR 010](docs/adrs/010-anomalias-y-panel.md)).
- **Its own health is visible**: CPU, memory and errors of every component, and which one has stopped ([ADR 011](docs/adrs/011-salud-de-los-procesos.md)).
- **Documented trade-offs, not just code**: every architectural decision has an [ADR](docs/adrs/) with alternatives considered and real mistakes made along the way.

## Prerequisites

- Python 3.12+
- Docker Desktop (running)
- `git`

## Full setup (target: <10 minutes)

### 1. Clone the repository

```bash
git clone https://github.com/Juan-sanchez-reulet/telemetry-ingestion-platform.git
cd telemetry-ingestion-platform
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

### 5. Start the infrastructure (Postgres + TimescaleDB, Redpanda)

```bash
docker compose up -d
```

Check that the containers are running:

```bash
docker ps
```

You should see `telemetry_db` and `telemetry_redpanda` with status `Up`.

### 6. Prepare the database and topics

Creates or migrates the tables, the row-level security policies, the unprivileged roles and the Redpanda topics:

```bash
python -m backend.admin preparar
```

### 7. Register a test device

Prints a new API key once. Only its SHA-256 hash is stored, so keep it:

```bash
python -m backend.admin alta-dispositivo rover-01
```

To read data from every device, register an operator instead (read-only): `python -m backend.admin alta-operador <name>`. Running either command again rotates the key.

### 8. Start the backend and the consumer

The API accepts events into Redpanda:

```bash
uvicorn backend.main:app --reload --port 8001
```

In another terminal, the consumer moves them to Postgres. Run more than one to scale (up to 12, one per partition):

```bash
python -m backend.consumidor
```

Optionally, in a third terminal, report the CPU and memory of the Postgres and Redpanda containers to the panel (the other processes report their own):

```bash
python -m backend.salud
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

### Quick look: the whole system with real trips

Needs Docker, step 3 and the dataset (`python -m gemelo.dataset`, 111 MB). It uses its own throwaway containers and never touches your database or `.env`:

```bash
python demo.py            # opens the panel; then type a component's name to kill it
python demo.py --caidas   # kills every component in turn and checks nothing is lost
```

### 10. Compare a real car with its simulation (optional)

Downloads the public dataset (111 MB, CC BY 4.0, not redistributed here), then replays a real trip and its simulation as two devices:

```bash
python -m gemelo.dataset
export ATLAS_CLAVE_REAL=$(python -m backend.admin alta-dispositivo coche-a)
export ATLAS_CLAVE_SIMULADO=$(python -m backend.admin alta-dispositivo coche-a-sim)
export ATLAS_CLAVE_OPERADOR=$(python -m backend.admin alta-operador comparador)

python -m gemelo.reproducir --coche A --grabaciones 'VehicleA_city_0020' --desfase-ms 120
python -m gemelo.comparar --dispositivo coche-a --inicio <start printed by the previous command>
```

To see it in the browser, start the analyser and open <http://localhost:8001/panel> with the operator key:

```bash
python -m backend.analizador
```

`--desfase-ms` breaks the real car's clock on purpose; the comparison should report about +120 ms. `python -m gemelo.calibrar` refits the simulator.

## Running the tests

```bash
# Unit tests (edge, no external dependencies)
pytest tests/unit/ -v

# Integration tests (require Postgres and Redpanda running, steps 5-6 already done)
pytest tests/integration/ -v

# Property-based tests (randomized case generation)
pytest tests/property/ -v

# Everything together
pytest tests/ -v
```

## Benchmark

Measures ingestion capacity and checks what was acknowledged against what was stored. Use a separate database:

```bash
python benchmarks/bench_ingesta.py --codigo current=. --postgres <container> --redpanda <container>
```

It also reports the CPU and memory of the API, the consumers, Postgres and Redpanda. Pass `--codigo` twice to compare two versions under the same load. `benchmarks/bench_consumidor.py` measures how the consumer scales and the end-to-end delay. Results are in `benchmarks/resultados/`.

## Project structure

```
telemetry-ingestion-platform/
├── shared/          # Data contract (TelemetryEvent)
├── edge/            # Collector, durable local queue, sync worker
├── backend/         # FastAPI, Redpanda consumer, PostgreSQL/TimescaleDB
├── gemelo/          # Real dataset replay, vehicle simulator, alignment and comparison
├── benchmarks/      # Ingestion benchmark and recorded results
├── tests/           # unit / integration / property / load
└── docs/            # Architecture diagram, ADRs, runbook
```

## Main endpoints

| Endpoint | Method | Description |
|---|---|---|
| `/events/batch` | POST | Event ingestion (requires `X-Api-Key` header). `202`: durable in Redpanda, not yet queryable |
| `/identity` | GET | Which device or operator a key belongs to |
| `/events` | GET | Query/export by device and time range — a device key reads only its own data, an operator key reads any device |
| `/comparisons` | GET | Latest real/simulated comparisons and their warnings — same scoping as `/events` |
| `/comparisons/trace` | GET | Real and simulated yaw rate of one trip, aligned, at 10 Hz |
| `/panel` | GET | Web panel. The page holds no data; it asks for a key |
| `/metrics` | GET | Observability metrics (latency, retry rate, gaps, rejections, etc.) — scoped to the device, or global for an operator, who also sees the backlog and the CPU, memory and errors of every component |

## System guarantees

| Guarantee | Mechanism |
|---|---|
| No event is lost on an edge process crash | SQLite persists before any sync attempt; verified by `test_recuperacion_tras_crash_simulado` |
| No accepted event is lost | Redpanda syncs to disk before the `202`; the consumer commits its offset only after the Postgres commit |
| A device's events keep their arrival order | Partitioned by `device_id`; on the edge, new events never overtake one waiting to be retried |
| Resending an event does not duplicate it on the backend | Unique `(device_id, event_id)` in its own table, written in the same transaction as the event |
| An event ID cannot stand for two different events | Content hash: same content is absorbed as a duplicate, different content is kept in a dead-letter topic and audited |
| Lost events are detectable | Per-device `sequence_number` + gap metric (`LAG()` in Postgres) |
| Retries never overwhelm the network or backend | Persisted exponential backoff, capped at 1 hour, not held in memory |
| One invalid event never blocks the rest of its batch | Validated against `TelemetryEvent` before the transaction; the others are accepted |
| A permanent failure (malformed batch, invalid event) is never retried forever | `SyncWorker` marks it `permanently_failed` instead of retrying with backoff |
| A wrong API key never costs data | `SyncWorker` checks who the key belongs to, pauses, keeps the events and resumes on its own once the key is fixed |
| Overload is bounded and visible | Redpanda absorbs spikes; above `BACKLOG_MAX_EVENTS` the API returns `503`, events wait on each edge's disk, and the edge retries with backoff and jitter |
| A device can only write and read its own data | Identity comes from the API key (stored as a SHA-256 hash) and Postgres row-level security enforces it, even if a query forgets its `WHERE` |
| The system can't be overwhelmed by abuse | Rate limiting (60/min per API key) + batch size limit (500 events) |
| Full access traceability | Audit log: successes, auth rejections, rate-limit rejections (never logs raw API keys) |

## Known technical debt

- Warnings are shown in the panel but not sent to anyone; low-tyre thresholds were measured on a single car
- Single-node Redpanda, without authentication or TLS: it survives process crashes, not losing the disk
- `event_ids` grows without limit: the retention policy is studied in ADR 007 but not automated
- Component health keeps only the latest reading, with no history and no alerts
- Metrics have no per-device breakdown (except health) and no pre-aggregation (Timescale continuous aggregates not used yet)
- TLS is documented but not implemented with real certificates
- SQLite has no explicit policy for a full disk beyond failing with a controlled exception

See [`docs/architecture.md`](docs/architecture.md) and the [PRD](PRD_physical_systems_telemetry_platform.md) for full detail.

## Additional documentation

- [`docs/architecture.md`](docs/architecture.md) — diagram and architecture decisions
- [`docs/adrs/`](docs/adrs/) — Architecture Decision Records
- [`docs/runbook.md`](docs/runbook.md) — operational incident-response procedures
- [`PRD_physical_systems_telemetry_platform.md`](PRD_physical_systems_telemetry_platform.md) — full decision history and project status

## Dataset

Kontos, J., Bódis, L., Vathy-Fogarassy, Á. (2024). *Experimental Sensor Data from Vehicles for Dynamic Vehicle Modeling*, v3. Mendeley Data. [doi:10.17632/x7n6jnjh36.3](https://doi.org/10.17632/x7n6jnjh36.3). CC BY 4.0. Values are converted from text to numbers, rounded to 4 decimals and split into one-second windows.

## Shutting everything down

```bash
docker compose down
```

(the `telemetry_data` volume persists data; use `docker compose down -v` if you want to delete it too)
