# Nghiên Cứu Và Xây Dựng Hệ Thống Xử Lý Dữ Liệu Lớn Phục Vụ Giám Sát Giao Thông Thời Gian Thực

> A big-data processing pipeline for real-time traffic monitoring — a Data
> Engineer internship project inspired by
> [TrafficPredictor](https://github.com/vinhky123/TrafficPredictor).
> Focus: production-style batch + streaming data engineering (Kafka, Spark,
> Airflow, dbt), not just a one-off script.

## Overview

This project ingests live traffic-flow data from a public traffic API,
processes it through a streaming + batch ETL pipeline, stores it in both a
low-latency serving store and an analytical warehouse, and serves speed
forecasts through a simple ML model and API.

It's built to demonstrate core Data Engineer skills end-to-end:
- Streaming ingestion (Kafka)
- Distributed data processing (Spark)
- Orchestration & scheduling (Airflow)
- Analytical modeling (dbt)
- Infrastructure as code (Terraform)
- Testing & CI (pytest, GitHub Actions)

## Architecture

```mermaid
flowchart LR
    A[Traffic API<br/>HERE-like source] -->|Extract| B[Kafka topic<br/>raw-traffic]
    B -->|Transform| C[Spark job<br/>clean + enrich]
    C -->|Load: serving| D[(DynamoDB / MongoDB)]
    C -->|Load: analytics| E[(PostgreSQL)]
    E --> F[dbt<br/>staging -> mart]
    D --> G[Flask API]
    F --> H[Model training<br/>Linear Regression / XGBoost]
    H --> G
    G --> I[Dashboard]

    J[Airflow] -.orchestrates.-> B
    J -.orchestrates.-> C
    J -.orchestrates.-> F
    J -.orchestrates.-> H
```

| Stage | Component | Purpose |
|---|---|---|
| Extract | Python script / Lambda | Pull raw traffic records from the source API |
| Buffer | Kafka | Decouple extraction from processing, simulate real-time streaming |
| Transform | Spark (batch / structured streaming) | Clean, validate, compute derived metrics (speed, congestion ratio, jam factor) |
| Load (serving) | DynamoDB / MongoDB | Low-latency reads for the API/dashboard |
| Load (analytics) | PostgreSQL + dbt | Historical data for analysis and model training |
| Orchestration | Airflow | Schedules and monitors every stage above |
| Modeling | scikit-learn / XGBoost | Speed forecasting |
| Serving | Flask REST API | Exposes current speed + forecast per segment |
| Infra | Terraform | Provisions cloud resources |
| CI | GitHub Actions | Runs lint + pytest on every push |

## Tech Stack

- **Language:** Python 3.11+
- **Streaming:** Apache Kafka
- **Processing:** Apache Spark
- **Orchestration:** Apache Airflow
- **Storage:** DynamoDB / MongoDB (serving), PostgreSQL (analytics)
- **Transformation (warehouse):** dbt
- **Modeling:** scikit-learn / XGBoost
- **API:** Flask
- **Infra:** Docker, Terraform
- **Testing/CI:** pytest, GitHub Actions

## Project Structure

```
traffic-de/
├── extract/
│   ├── here_client.py      # Extract: polls HERE Traffic Flow API, saves raw snapshots (+ optional Kafka publish)
│   └── regions.py          # Collection areas (Hanoi hot-spots), checked not to overlap
├── streaming/
│   ├── messages.py         # Shape of messages on the raw-traffic topic
│   ├── producer.py         # Publish snapshots to Kafka (live or replay from files)
│   ├── consumer.py         # Kafka -> adapt -> transform -> sink / dead-letter queue
│   └── sink.py             # Temporary Load step: JSON-lines files (data/clean/)
├── spark_jobs/
│   └── transform_job.py    # Spark batch Transform: data/raw -> Parquet (clean/latest/rejected)
├── load/
│   ├── schema.sql          # PostgreSQL tables: traffic_readings (history), latest_readings
│   └── postgres_loader.py  # Load step: curated Parquet -> PostgreSQL (idempotent upsert)
├── transform/
│   ├── adapters.py         # Raw API shape -> flat record (segment id, m/s, closed roads)
│   └── transform.py        # Core Transform-step functions (pure, unit-tested)
├── tests/                  # pytest suites for every module above
├── data/samples/           # 3 real snapshots used by tests
├── docs/architecture-notes.md
├── Dockerfile              # Collector image
├── docker-compose.yml      # Kafka (local dev) + 24/7 collector service
└── requirements.txt
```

`data/raw/` (collected snapshots), `data/clean/` (transform output) and `logs/`
are generated locally and git-ignored.

## Data Collection Areas

One API request per area per poll (see `extract/regions.py`):

| Area | Shape | Covers |
|---|---|---|
| `trung_tam` | bbox | Hoan Kiem / Hai Ba Trung (matches `data/samples/`) |
| `nga_tu_so` | circle, 800 m | Truong Chinh, Lang, Tay Son, Nguyen Trai |
| `tran_duy_hung` | circle, 1800 m | Ring Road 3, Thanh Xuan - Cau Giay corridor |

## Quick Start

```bash
git clone https://github.com/NguyenHiep2005/TrafficPredictorCongestion.git
cd TrafficPredictorCongestion
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

pytest -v                                   # run the unit tests

echo "HERE_API_KEY=your-key" > .env          # never commit this file
python -m extract.here_client --once        # collect one snapshot per area
python -m extract.here_client               # collect continuously (every 300 s)
```

### Run the whole pipeline (Docker)

```bash
docker compose up -d --build        # Kafka + collector + consumer (needs HERE_API_KEY in .env)
docker compose ps                   # all three should be Up (collector: healthy)
docker logs -f traffic-collector    # live collector log
docker logs -f traffic-consumer     # live consumer log
```

```
HERE API -> collector -> data/raw/*.json -> Kafka "raw-traffic" -> consumer -> data/clean/*.jsonl
                                                  (bad messages -> "raw-traffic-dlq")
```

- **Files are the durable store, Kafka is fed from them.** The collector keeps
  collecting even if Kafka is down. Snapshots not yet delivered are tracked in
  `data/raw/.published`; after an outage the next poll delivers the whole
  backlog, and a restart never re-sends files that were already delivered.
- Kafka data lives in a Docker volume, so it survives container restarts.
- Delivery is at-least-once: after a crash a batch may be processed twice, so the
  real Load step must upsert on `(segment_id, timestamp)`.
- Docker restarts all three services after crashes and after Docker Desktop /
  Windows restarts. For that to work after a Windows reboot, enable Docker
  Desktop -> Settings -> General -> "Start Docker Desktop when you sign in".
- If you reset Kafka (e.g. `docker compose down -v`), delete `data/raw/.published`
  so everything is delivered again.

Without Docker (for development), replay stored snapshots by hand:

```bash
python -m streaming.producer --from-files data/raw    # replay (re-sends everything)
python -m streaming.consumer --bootstrap localhost:9092
```

### Spark batch job

```bash
python -m spark_jobs.transform_job                    # data/raw -> data/curated
python -m spark_jobs.transform_job --input data/samples --output /tmp/curated
```

Output (Parquet unless noted):

| Path | Content |
|---|---|
| `data/curated/clean/date=YYYY-MM-DD/region=<name>/` | full history, one row per segment per reading |
| `data/curated/latest/` | newest reading of each segment (what a serving store would hold) |
| `data/curated/rejected/` (JSON) | rows that failed validation, with the reason |

It applies the same rules as the Python Transform (`tests/test_spark_job.py` checks
identical segment ids and values on real data), is idempotent, and is a full
recompute: run it on the whole raw directory, not on a subset. Dates are UTC days.
Needs Java (tested with 17).

### Load into PostgreSQL

```bash
docker compose up -d postgres                 # PostgreSQL on 127.0.0.1:5433 (db/user: traffic)
python -m spark_jobs.transform_job            # data/raw -> data/curated (Parquet)
python -m load.postgres_loader                # data/curated/clean -> PostgreSQL
python -m load.postgres_loader --since 2026-11-24   # only recent days
```

| Table | Content | Key |
|---|---|---|
| `traffic_readings` | full history, one row per segment per reading | `(segment_id, ts)` |
| `latest_readings` | newest reading per segment (never moves back in time) | `segment_id` |

The loader upserts, so running it again (or on overlapping data) never duplicates
rows and rewrites nothing that did not change; each run is a single transaction.
When the same reading arrives from two overlapping regions (identical values in
practice), one row is kept deterministically. Default connection settings match
`docker-compose.yml`; override with `POSTGRES_HOST/PORT/DB/USER/PASSWORD`. The
default password is for local development only (the port is bound to localhost).

```bash
docker exec -it traffic-postgres psql -U traffic -d traffic -c \
  "select segment_id, region, speed_kmh, jam_factor from latest_readings order by jam_factor desc limit 5"
```

## Running Tests

```bash
pytest -v                                              # verbose test run
pytest --cov=transform --cov=extract --cov=streaming --cov=spark_jobs --cov=load   # with coverage report
```

Unit tests never touch the network or a Kafka broker (HTTP and Kafka are
faked). The real-broker path is verified manually with `docker compose up -d`
and the commands above.

## Why This Architecture

See [`docs/architecture-notes.md`](docs/architecture-notes.md) for the
reasoning behind each technology choice and the trade-offs considered.

## Status / Roadmap

- [x] Transform module + unit tests
- [x] Extract: HERE API poller, multi-area collection, raw snapshot storage
- [x] Adapter (raw API → Transform input), closed-road handling
- [x] Kafka producer/consumer for Extract → Transform *(unit-tested and verified end-to-end against a local broker, incl. dead-letter queue)*
- [x] Spark batch job for Transform *(Parquet output; streaming variant not done)*
- [x] PostgreSQL Load step (history + latest, idempotent upsert)
- [ ] DynamoDB/MongoDB serving store *(optional; `latest_readings` in PostgreSQL covers "current speed" for now)*
- [ ] Airflow DAGs for orchestration
- [ ] dbt models (staging → mart)
- [ ] Forecasting model (Linear Regression / XGBoost) + Flask API
- [ ] Terraform infrastructure
- [ ] CI pipeline (GitHub Actions)

## Acknowledgments

Architecture inspired by [TrafficPredictor](https://github.com/vinhky123/TrafficPredictor)
by vinhky123. This project re-implements the idea with a Data-Engineer-focused
scope (Kafka + Spark + Airflow + dbt) rather than the original's
serverless/AWS + transformer-model approach.
