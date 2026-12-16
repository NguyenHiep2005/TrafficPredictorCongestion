# Nghiên Cứu Và Xây Dựng Hệ Thống Xử Lý Dữ Liệu Lớn Phục Vụ Giám Sát Giao Thông Thời Gian Thực



## Overview

This project ingests live traffic-flow data from a public traffic API,
processes it through a streaming + batch ETL pipeline, stores it in a single
PostgreSQL warehouse (full history + latest reading per road segment), and
serves speed forecasts through a simple ML model and API.

It's built to demonstrate core Data Engineer skills end-to-end:
- Streaming ingestion (Kafka)
- Distributed data processing (Spark)
- Orchestration & scheduling (Airflow)
- Analytical modeling (dbt)
- Containerised deployment (Docker Compose)
- Testing & CI (pytest, GitHub Actions)

## Architecture

```mermaid
flowchart LR
    A[HERE Traffic Flow API] -->|Extract, every 5 min| B[(data/raw<br/>JSON snapshots<br/>durable store)]

    B -->|publish, with catch-up| K[[Kafka<br/>raw-traffic]]
    K -->|consume + transform| N[(data/clean<br/>JSON lines)]
    K -->|upsert, within seconds| E
    K -.bad messages.-> DLQ[[raw-traffic-dlq]]

    B -->|Spark batch transform| C[(data/curated<br/>Parquet)]
    C -->|Load: idempotent upsert| E[(PostgreSQL<br/>history + latest)]

    E -->|dbt build| F[(analytics_marts<br/>hourly + profile tables)]
    F -.-> H[Model training every 6 h<br/>Linear Regression / XGBoost]
    E -->|5-min readings| H
    E --> G[Flask API<br/>current speed + forecast]
    F --> G
    H -->|model file| G
    G --> I[Map dashboard<br/>+ routing]

    J[Airflow] -.orchestrates.-> C
    J -.orchestrates.-> E
    J -.orchestrates.-> F
    J -.orchestrates.-> H

```

Two paths start from the raw files and write the same PostgreSQL tables with
the same idempotent upsert, so they never duplicate each other:

- **Streaming path** (Kafka -> consumer -> PostgreSQL + `data/clean`): every
  5-minute poll reaches `latest_readings` within seconds, so the map is live.
  Unusable messages go to a dead-letter topic.
- **Batch path** (hourly Spark -> Parquet -> PostgreSQL): recomputes the full
  history with the same rules and re-loads recent days, which repairs anything
  the stream missed (e.g. while the consumer was down).

| Stage | Component | Purpose | Status |
|---|---|---|---|
| Extract | Python poller (`extract/`) | Pull traffic flow for 3 Hanoi areas every 5 minutes, save raw snapshots | done |
| Buffer | Kafka (`streaming/`) | Decouple extraction from processing; catch-up after outages; dead-letter topic | done |
| Transform (stream) | Kafka consumer (`streaming/consumer.py`) | Clean, validate, compute speed, congestion ratio, jam factor per message | done |
| Transform (batch) | Spark (`spark_jobs/`) | Same rules as above over the whole raw history, written as Parquet | done |
| Load | PostgreSQL (`load/`) | `traffic_readings` (history) + `latest_readings` (newest per segment) | done |
| Warehouse modeling | dbt (`dbt/`) | Staging view + 4 mart tables on top of PostgreSQL, with data tests | done |
| Modeling | scikit-learn / XGBoost (`forecast/`) | Speed per segment 5, 10 and 30 minutes after each reading, compared with two simple baselines; retrained every 6 hours | done |
| Serving | Flask REST API (`api/`) | Current speed (from `latest_readings`) + 5/10/30-minute forecast per segment | done |
| Dashboard | Leaflet map served by the API (`api/static/`, `routing/`) | Segments coloured by congestion, per-area stats, details + forecast, fastest route inside the areas | done |
| Orchestration | Airflow (`dags/`) | Every hour: Spark -> Load -> dbt + freshness check; every 6 hours: retrain the forecast | done |
| Deployment | Docker Compose | Kafka, collector, consumer, PostgreSQL and Airflow run as local services | done |
| CI | GitHub Actions (`.github/workflows/`) | Lint, tests and an end-to-end Spark -> PostgreSQL -> dbt check on every push | done |

### Scope decisions

- **One store, not two.** An earlier plan added a DynamoDB/MongoDB serving
  store next to PostgreSQL. It was dropped: `latest_readings` (a few hundred
  rows, keyed by `segment_id`) already answers "current speed of segment X",
  and a second store would add synchronisation work without a real need.
- **No Terraform.** Everything runs locally in Docker Compose, so there are no
  cloud resources to provision. It will be reconsidered only if the project is
  deployed to a cloud.
- **Kafka and Spark are deliberate over-engineering.** At about 2 messages per
  second and about 15 MB of curated output, plain Python would be enough. They are
  used to practise streaming and distributed processing; the design keeps the
  files in `data/raw` as the source of truth, so the pipeline does not depend
  on them for durability. See [`docs/architecture-notes.md`](docs/architecture-notes.md).

## Tech Stack

- **Language:** Python 3.11+
- **Streaming:** Apache Kafka
- **Processing:** Apache Spark
- **Storage:** PostgreSQL (history + latest), Parquet and JSON files (intermediate)
- **Orchestration:** Apache Airflow 3
- **Transformation (warehouse):** dbt (dbt-postgres)
- **Modeling:** pandas, scikit-learn, XGBoost
- **API:** Flask
- **Infra:** Docker, Docker Compose
- **Testing/CI:** pytest, ruff, GitHub Actions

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
│   ├── postgres_loader.py  # Load step: curated Parquet -> PostgreSQL (idempotent upsert)
│   ├── quality.py          # Freshness check: fail if the newest reading is too old
│   └── segments.py         # Segment names and shapes from raw snapshots -> segment_geometry
├── dbt/                    # dbt project: staging view + marts (hourly, profile, area) + data tests
├── dags/
│   ├── traffic_batch.py    # Airflow DAG, hourly: Spark -> Load -> dbt + freshness check
│   └── traffic_train.py    # Airflow DAG, every 6 hours: retrain the forecast models
├── forecast/
│   ├── features.py         # 5-minute readings -> training rows (speeds 5/10/15 min back, targets 5/10/30 ahead)
│   ├── models.py           # Model classes (change-of-speed wrapper, Linear Regression, XGBoost)
│   ├── train.py            # Time-based evaluation vs baselines, saves models/speed_forecast.joblib
│   └── predict.py          # 5/10/30-minute forecast for one segment (used by the API)
├── api/
│   ├── app.py              # Flask API: segments, current speed, forecast, map data, routing
│   ├── dashboard.py        # Segment status (free/busy/congested), per-area stats, road-name search
│   └── static/             # Map page (Leaflet): index.html, app.js, style.css
├── routing/
│   └── graph.py            # Road graph from segment shapes + Dijkstra on current speeds
├── transform/
│   ├── adapters.py         # Raw API shape -> flat record (segment id, m/s, closed roads)
│   └── transform.py        # Core Transform-step functions (pure, unit-tested)
├── tests/                  # pytest suites for every module above
├── scripts/e2e_samples.sh  # End-to-end check on data/samples (used by CI)
├── .github/workflows/ci.yml  # CI: lint, tests, end-to-end check
├── data/samples/           # 3 real snapshots used by tests
├── docs/architecture-notes.md
├── Dockerfile              # Image shared by the collector and the consumer
├── Dockerfile.airflow      # Airflow + Java 17 + PySpark, runs the batch steps
├── Dockerfile.api          # API + map dashboard service
├── docker-compose.yml      # Kafka, collector, consumer, PostgreSQL, Airflow (local, 24/7)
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
docker compose up -d --build        # every service (needs HERE_API_KEY in .env)
docker compose ps                   # all seven should be Up (collector, postgres, airflow-db: healthy)
# map dashboard: http://localhost:5000   Airflow: http://localhost:8080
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
- Docker restarts all services after crashes and after Docker Desktop /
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

### Orchestration (Airflow)

The Spark job and the Load no longer need to be run by hand: the `airflow`
service runs [`dags/traffic_batch.py`](dags/traffic_batch.py) every hour.
[`dags/traffic_train.py`](dags/traffic_train.py) retrains the forecast every 6 hours at
half past 2, 8, 14 and 20 h Hanoi time (Airflow image: separate virtualenvs for dbt and for training).

```
spark_transform  ->  load_postgres  ->  dbt_build        (analytics tables + data tests)
                                    ->  check_freshness  (fail if newest reading > 2 h old)
```

```bash
docker compose up -d --build airflow-db airflow   # first start (builds the image, ~ a few minutes)
# UI: http://localhost:8080  (local only; login disabled for local development)
docker exec traffic-airflow airflow dags list-runs traffic_batch   # recent runs and their state
python -m load.quality                                             # the same freshness check, by hand
```

- Every task is one of the project's own command-line programs, so each step
  can still be run and tested without Airflow.
- `max_active_runs=1`: two Spark runs never write `data/curated` at once.
  `catchup=False`: each run recomputes everything, so missed hours need no backfill.
- A run takes about 2 minutes on ~3 weeks of data (1.1 M rows); Spark is most of it.
- `check_freshness` failing means something upstream stopped (collector,
  Spark or Load): look at the failed run in the UI, then `docker logs traffic-collector`.
- Airflow keeps its own metadata in a separate PostgreSQL (`airflow-db`), not
  in the traffic database.
- The image adds Java 17 (Spark 3.5 does not support the Java 21 shipped by
  the Airflow base image) and runs as uid 1000 so files stay deletable from WSL.
- After a Windows reboot Docker Desktop may start the container before the WSL
  project folder is ready, which leaves its mounted folders empty. The container
  then exits on purpose and Docker restarts it until the folders are there.

### Branches and the running stack

The containers mount the project folders directly, so `git switch` to a branch
that lacks `dags/` or `dbt/` changes what Airflow sees while it runs. When a
folder is deleted and re-created by git, the container keeps pointing at the
deleted one; recreate it with `docker compose up -d --force-recreate airflow`.
Keep the stack on `main` (or one branch) while it runs.

### Analytics models (dbt)

[`dbt/`](dbt/) turns the raw history into tables for analysis and for the
forecasting model. They live in their own schemas, next to the loader's tables
in `public`.

| Model | Schema | Grain (one row per ...) | Use |
|---|---|---|---|
| `stg_traffic_readings` (view) | `analytics_staging` | segment x reading | adds Hanoi local time, weekday/weekend, congested flag (jam factor >= 5) |
| `dim_segments` | `analytics_marts` | segment | area, first/last seen, typical free-flow speed |
| `fct_segment_hourly` | `analytics_marts` | segment x local hour | hourly averages for analysis |
| `mart_congestion_profile` | `analytics_marts` | segment x weekday/weekend x hour of day | "how congested is X usually at 17h"; the baseline a model must beat. `is_reliable` = backed by >= 3 days |
| `mart_region_hourly` | `analytics_marts` | area x local hour | share of congested readings per area |

```bash
cd dbt
dbt build --profiles-dir .            # build all models and run their 20 data tests
dbt source freshness --profiles-dir . # is public.traffic_readings recent?
```

Tests check keys are unique (custom `unique_combination` test), values stay in
range (custom `in_range`), areas are known and every hourly row has a segment.
A full build takes about 5 seconds. Connection settings and defaults are the
same as the loader's (`POSTGRES_HOST/PORT/DB/USER/PASSWORD`).

```bash
docker exec -it traffic-postgres psql -U traffic -d traffic -c \
  "select region, local_hour, avg(avg_jam_factor) from analytics_marts.mart_congestion_profile
   where day_type = 'weekday' group by 1, 2 order by 1, 2"
```

### Forecasting (5, 10 and 30 minutes ahead)

[`forecast/`](forecast/) predicts the **speed of a segment 5, 10 and 30 minutes
after its latest reading** (one model per horizon), from the 5-minute readings
in `traffic_readings`. Inputs: the speed at the reading and 5, 10, 15 minutes
before it, jam factor, free-flow speed, time of day and weekend flag of the
forecast moment, and the segment's usual speed at that hour. Readings arrive
roughly every 5 minutes, so "the speed at t+5" is the reading nearest to t+5
within 2.5 minutes; collection gaps are never filled in.

```bash
python -m forecast.train      # evaluate, then save models/speed_forecast.joblib + _metrics.json
```

The evaluation is time-based: the models learn from earlier days and are
scored on the last 4 days, which they never saw (the "usual speed" is also
computed from the training days only). Mean absolute error in km/h on
2026-12-12 .. 12-15 (Hanoi time), 240 000-270 000 readings per horizon:

| Ahead | no change (persistence) | usual speed (profile) | Linear Regression | **XGBoost** (saved) |
|---|---|---|---|---|
| +5 min | 1.494 | 2.372 | 1.700 | **1.429** (-4%) |
| +10 min | 2.101 | 2.371 | 2.117 | **1.889** (-10%) |
| +30 min | 2.719 | 2.373 | 2.321 | **2.210** (-19%) |

Speeds from HERE are whole km/h and 58% of them are unchanged 5 minutes later,
so "no change" is a hard baseline at short horizons. A first version trained
XGBoost on squared error and **lost** to it at +5 minutes (1.66 vs 1.49): squared
error pulls predictions towards averages. The models now predict the **change**
from the current speed and XGBoost minimises the **absolute** error (the measure
it is scored with); that beats "no change" at every horizon, more the further
ahead. The data covers only part of each day (mostly 06:00-22:00, see
`check_coverage.py`), so night-time forecasts rest on little data. The
`traffic_train` DAG retrains every 6 hours (02:30, 08:30, 14:30, 20:30 Hanoi
time, about 4 minutes); every forecast request also uses the segment's newest
readings, so forecasts follow each 5-minute update even between retrainings.

Each forecast is also labelled **free / busy / congested** with the map's rule
(predicted speed against the segment's free-flow speed), and the page sums it
up in one sentence, e.g. "Dự báo chuyển sang đông lúc 18:04 (sau 10 phút)".

### REST API

```bash
docker compose up -d --build api   # http://localhost:5000 (needs PostgreSQL and models/speed_forecast.joblib)
curl http://localhost:5000/segments/d1e57d53ff93/forecast
python -m api.app                  # the same without Docker
```

| Endpoint | Returns |
|---|---|
| `GET /health` | service status and model name |
| `GET /model` | how the model was evaluated (MAE of every method) |
| `GET /segments` | all segments with their area |
| `GET /segments/<id>` | newest reading of the segment (`latest_readings`) |
| `GET /segments/<id>/forecast` | expected speed 5, 10 and 30 minutes after the latest reading |
| `GET /` | the map dashboard |
| `GET /api/map` | every segment with shape, status and speed; per-area counts; most congested |
| `GET /api/places?q=ba trieu` | road names matching the text (accents ignored) |
| `GET /api/route?from=lat,lng&to=lat,lng` | fastest route at current speeds |

```json
{"segment_id": "d1e57d53ff93", "updated_at_local": "2026-12-15T17:29", "speed_now_kmh": 17.0, "basis": "model",
 "forecasts": [{"minutes_ahead": 5,  "at_local": "2026-12-15T17:34", "predicted_speed_kmh": 16.9},
               {"minutes_ahead": 10, "at_local": "2026-12-15T17:39", "predicted_speed_kmh": 15.4},
               {"minutes_ahead": 30, "at_local": "2026-12-15T17:59", "predicted_speed_kmh": 13.4}], ...}
```

If the segment's latest reading is more than 30 minutes old (collection
stopped), `basis` is `profile`: the answers are the segment's usual speed at now
+5/+10/+30 minutes instead of model forecasts. The API only reads; it re-reads the model
file whenever it changes, so each retraining is picked up automatically. It uses Flask's development server,
bound to localhost: fine for a demo, not for production. Only load model files
you created yourself (they are pickles).

### Map dashboard and routing

Open **http://localhost:5000**. The `api` service in docker-compose.yml runs it
24/7 like the other services (without Docker: `python -m api.app`).

- Every segment is drawn on an OpenStreetMap background and coloured from its
  newest reading: **green** at least 80% of its free-flow speed (jam factor < 2),
  **orange** 50-80%, **red** below 50% (jam factor >= 5, the dbt `is_congested`
  threshold), black if closed, grey if the reading is more than 2 hours old.
  Colours are relative to each road's own normal speed, so a narrow street at
  20 km/h is not called congested.
- The side panel shows free/busy/congested counts per area and the ten most
  congested segments. Clicking a segment shows its speed, jam factor, update
  time and the forecasts for 5, 10 and 30 minutes after that update.
- **Routing** (type a road name, accents optional, or pick points on the map):
  the segments' shapes become a directed road graph (one-way streets stay
  one-way), each edge costs its driving time at the current speed, and
  Dijkstra's algorithm finds the quickest route. The answer shows distance,
  time now vs. with free-flowing traffic, and how many congested pieces it uses.
- **Limits.** Routing only works inside the three collection areas and only on
  the roads HERE reports (main roads). Points in different areas, or roads that
  do not touch in the data, give "no connected road". Road names come from HERE
  without Vietnamese accents.
- **Unnamed segments.** HERE gives no name for 45 of the 665 segments (ramps,
  connectors, bridge approaches). Their name is inferred from the named roads
  their two ends touch (within 40 m), e.g. "Nối Pho Quan Thanh → Duong Thanh
  Nien"; otherwise "Gần X" for the nearest named road within 300 m. Inferred
  names are shown in italics and are not offered in the road-name search.
- The page refreshes every minute; the time in the header is the newest reading.

Names and shapes are not part of the speed data: `python -m load.segments`
(run hourly by Airflow, `--all` for a first full load) reads them from the raw
snapshots into `segment_geometry` and infers the missing names.
Schema creation (`load/schema.sql`) only runs when something is missing: with
three writers loading concurrently, running DDL on every load could deadlock. The page loads Leaflet from unpkg.com (with
integrity hashes) and map tiles from openstreetmap.org, so it needs internet;
OpenStreetMap's tile servers are meant for light use like this demo.

## Running Tests

```bash
ruff check .                                           # lint (settings in ruff.toml)
pytest -v                                              # verbose test run
pytest --cov=transform --cov=extract --cov=streaming --cov=spark_jobs --cov=load   # with coverage report
```

Unit tests never touch the network or a Kafka broker (HTTP and Kafka are
faked). Tests that need PostgreSQL use their own throw-away schema and are
skipped when it is not running; Spark tests need Java. The real-broker path is
verified manually with `docker compose up -d` and the commands above.

### Continuous integration

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs on every push to
`main` and every pull request, on a fresh GitHub machine with its own
PostgreSQL and Java 17 (no secrets, no HERE API calls):

1. `ruff check .`
2. the Airflow DAGs compile
3. `pytest -v -rs` (PostgreSQL and Spark tests included)
4. [`scripts/e2e_samples.sh`](scripts/e2e_samples.sh): Spark on `data/samples`
   -> PostgreSQL load -> freshness check -> `dbt build` (models + data tests)

The end-to-end script writes sample rows into the database it points at, so
it refuses to run unless `E2E_DATABASE_IS_THROWAWAY=1` is set. To run it
locally, use a separate database, never the one in docker-compose.yml:

```bash
docker run -d --rm --name ci-pg -e POSTGRES_DB=traffic -e POSTGRES_USER=traffic \
  -e POSTGRES_PASSWORD=traffic_dev -p 127.0.0.1:5544:5432 postgres:15-alpine
POSTGRES_PORT=5544 E2E_DATABASE_IS_THROWAWAY=1 scripts/e2e_samples.sh
docker stop ci-pg
```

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
- [x] Airflow DAG: hourly Spark -> Load -> dbt + freshness check
- [x] dbt models (staging → marts) with data tests, run hourly by Airflow
- [x] Forecasting model (Linear Regression / XGBoost) + Flask API, retrained every 6 hours by Airflow
- [x] Map dashboard: congestion map, per-area stats, details + forecast, routing inside the collection areas
- [x] CI pipeline (GitHub Actions): lint, tests, end-to-end check on sample data

*Dropped:* DynamoDB/MongoDB serving store (PostgreSQL `latest_readings` covers
"current speed") and Terraform (no cloud resources to provision). See
[Scope decisions](#scope-decisions).

