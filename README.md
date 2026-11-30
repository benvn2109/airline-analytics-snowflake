# ✈️ Airline Analytics — End-to-End Analytics Engineering Pipeline

An automated ELT pipeline that pulls real flight data from the **OpenSky Network API**, lands it in **Snowflake**, transforms it through a **dbt medallion architecture** (bronze → silver → gold), orchestrates everything with **Apache Airflow**, and serves insights in a **Streamlit** dashboard.

```mermaid
flowchart LR
    A[OpenSky API] -->|extract| B[Airflow<br/>extraction DAG]
    B -->|load raw| C[(Snowflake<br/>RAW)]
    C --> D[dbt Bronze<br/>views]
    D --> E[dbt Silver<br/>cleaned tables]
    E --> F[dbt Gold<br/>analytics tables]
    F --> G[Streamlit<br/>dashboard]
```

## Tech stack

| Layer | Tool |
|---|---|
| Source | OpenSky Network REST API (OAuth2 client credentials) |
| Orchestration | Apache Airflow (Docker Compose, LocalExecutor, Postgres metadata DB) |
| Warehouse | Snowflake |
| Transformation | dbt (+ `dbt_utils`) |
| Visualisation | Streamlit + Plotly |
| Dev environment | GitHub Codespaces (devcontainer) |

## How the pipeline works

**00:00 UTC — `opensky_flights_to_snowflake` DAG**
1. `extract_flights`: calls the OpenSky API for each tracked airport (KJFK, EGLL, LFPG, RJTT, OMDB, YSSY)
2. `load_to_snowflake`: batch-inserts raw records into `RAW.RAW_FLIGHTS`
3. `log_summary`: logs row counts

**01:00 UTC — `dbt_transform` DAG**
1. `dbt_deps` → `dbt_seed` → `dbt_run` → `dbt_test`

Raw data is loaded untransformed (ELT); all cleaning and modelling happens in dbt.

## Data model

| Layer | Models | Purpose |
|---|---|---|
| **Bronze** | `brz_raw_flights` (view) | Thin reference layer over the raw source |
| **Silver** | `slv_flights`, `slv_airports`, `slv_airlines` | Deduplication (`ROW_NUMBER()`), type casting, surrogate keys, calculated fields such as `flight_duration_minutes` |
| **Gold** | `gld_daily_airport_traffic`, `gld_route_analysis`, `gld_hourly_flight_activity`, `gld_airline_traffic` | Business-ready aggregates joined to airport and airline dimensions |
| **Seeds** | `seed_airports.csv`, `seed_airlines.csv` | Static reference data |

Data quality is enforced with dbt tests (`unique`, `not_null`, `accepted_values`, `accepted_range`) using error vs. warn severity levels.

## Project structure

```
.
├── .devcontainer/            # Codespaces configuration
├── dags/
│   ├── opensky_flights_to_snowflake.py
│   └── dbt_transform_dag.py
├── include/
│   ├── opensky_client.py     # OAuth2, token refresh, retries
│   └── snowflake_loader.py   # parameterised batch inserts
├── dbt/
│   ├── models/{bronze,silver,gold}/
│   ├── seeds/
│   ├── macros/               # custom schema naming
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── packages.yml
├── streamlit/
│   └── backfill_dashboard.py
├── backfill_7days.py         # standalone 7-day historical backfill
├── docker-compose.yaml
├── Dockerfile
├── requirements.txt
└── .env.example
```

## Getting started

### Prerequisites
- GitHub account (Codespaces) or Docker installed locally
- Snowflake account (free trial works)
- OpenSky Network account with OAuth2 client credentials

### 1. Configure credentials
```bash
cp .env.example .env
```
Fill in your `OPENSKY_CLIENT_ID`, `OPENSKY_CLIENT_SECRET` and `SNOWFLAKE_*` values. `.env` is git-ignored, so never commit real credentials.

### 2. Set up Snowflake
```sql
CREATE DATABASE AIRLINE_ANALYTICS;
CREATE SCHEMA RAW;
CREATE WAREHOUSE TRANSFORM_WH WITH WAREHOUSE_SIZE = 'XSMALL';
-- then create RAW.RAW_FLIGHTS (landing table)
```

### 3. Start Airflow
```bash
docker compose up -d
```
Open the Airflow UI at http://localhost:8080 (default login `airflow` / `airflow`), unpause both DAGs and trigger them.

### 4. (Optional) Backfill 7 days of history
```bash
python backfill_7days.py
```
Writes to a separate `BACKFILL` schema without touching the main pipeline tables.

### 5. Run the dashboard
```bash
pip install streamlit
streamlit run streamlit/backfill_dashboard.py
```

## Dashboard

**Airport Operations Intelligence**: built for an airport operations director, covering capacity planning, peak-hour management, airline concentration risk and peer-airport benchmarking.

![Dashboard](D:\README\dashboard1.png)

![Dashboard2](D:\README\dashboard2.png)

## Data quality issues handled
- Duplicate records from repeated DAG runs, deduplicated in silver
- Missing airport names for connecting airports, fixed with an expanded seed file
- Circular flights (same departure and arrival airport)
- Unrealistic durations (over 16 hours) flagged by tests
- OAuth token expiry, handled with token caching and refresh

## Limitations
- OpenSky's free tier has rate limits and roughly a 2-hour data delay
- DAG ordering uses a schedule offset rather than sensors or Airflow Datasets

## Possible next steps
- Replace the time offset with an `ExternalTaskSensor` or Airflow Datasets
- Add a `prod` dbt target and CI (e.g. GitHub Actions running `dbt build`)
- Incremental silver models for larger data volumes
