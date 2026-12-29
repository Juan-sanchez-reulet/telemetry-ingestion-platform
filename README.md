# ATLAS

[![Tests](https://github.com/Juan-sanchez-reulet/telemetry-ingestion-platform/actions/workflows/tests.yml/badge.svg)](https://github.com/Juan-sanchez-reulet/telemetry-ingestion-platform/actions/workflows/tests.yml)

ATLAS collects sensor data from cars and compares it with what a simulator says they should have measured. It warns about low tyres, wrong clocks, slow steering response and missing data.

```
device ──► API ──► Redpanda ──► consumers ──► Postgres ◄── analyser
(SQLite)                                          │
                                                  └──► API ──► web panel
```

- Data waits on the device's disk when the network is down, and in Redpanda when the database is down.
- Resending an event does not store it twice.
- Each device can only read and write its own data.

## Results

Measured on one laptop (Apple M4), against the first version of this project:

| | First version | ATLAS |
|---|---|---|
| Events stored per second | 2,653 to 4,152 | 23,936 to 31,418 |
| CPU per event | 1,503 µs | 121 µs |
| Memory | 468 MB | 1,243 MB |

Killing the device, the API, a consumer, Redpanda and Postgres one by one, all 860 events sent were stored, with no duplicates.

More results and the limitations are in the [report](docs/informe.md) (in Spanish).

## Try it

You need Python 3.12 and Docker running.

```bash
git clone https://github.com/Juan-sanchez-reulet/telemetry-ingestion-platform.git
cd telemetry-ingestion-platform
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m gemelo.dataset   # downloads the driving data, 111 MB
python demo.py
```

The demo opens the panel with four example cars. Type the name of a component to kill it and check that nothing is lost. It uses its own containers and deletes them at the end.

## Run it yourself

```bash
cp .env.example .env                              # change the passwords
docker compose up -d                              # Postgres and Redpanda
python -m backend.admin preparar                  # tables, roles and topics
python -m backend.admin alta-dispositivo rover-01 # prints the device's key
python -m backend.admin alta-operador me          # prints a key that can read every device
```

Then start each one in its own terminal:

```bash
uvicorn backend.main:app --port 8001
python -m backend.consumidor
python -m backend.analizador
python -m backend.salud
```

The panel is at <http://localhost:8001/panel> and asks for the operator's key. The endpoints are listed at <http://localhost:8001/docs>.

## Tests

The integration tests empty the tables, so do not run them on a database you care about.

```bash
pytest tests/unit tests/property   # no services needed
pytest tests/integration           # needs Postgres and Redpanda
```

## Folders

| Folder | Contents |
|---|---|
| `edge/` | Runs on the device: local queue and sending |
| `backend/` | API, consumer, analyser, panel and database |
| `gemelo/` | Real trips, car simulator and comparison |
| `shared/` | Event format |
| `benchmarks/` | Benchmarks and their results |
| `docs/` | [Architecture](docs/architecture.md), [design decisions](docs/adrs/) and [troubleshooting](docs/runbook.md), in Spanish |

## Data

The trips come from Kontos, J., Bódis, L., Vathy-Fogarassy, Á. (2024), *Experimental Sensor Data from Vehicles for Dynamic Vehicle Modeling*, v3, Mendeley Data, [doi:10.17632/x7n6jnjh36.3](https://doi.org/10.17632/x7n6jnjh36.3), CC BY 4.0. They are not included here. ATLAS converts the values to numbers, rounds them to 4 decimals and splits them into one-second windows.

## License

[MIT](LICENSE)
