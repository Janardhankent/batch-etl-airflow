# Batch ETL Pipeline on Airflow

A production-style batch ETL pipeline: pulls order data from a source-system
CSV drop and a product-catalog REST API, validates data quality, transforms
into an analytics-ready fact table, stages the result in S3, and merges it
into Snowflake — orchestrated end-to-end by an Airflow DAG.

Built by [Janardhan Reddy Dondeti](https://github.com/Janardhankent) as part
of a [Data Engineer portfolio](https://janardhankent.github.io/portfolio/).

## Why this project

Most tutorial ETL projects stop at "extract, print, done." This one includes
the parts that actually separate a demo from something you'd trust in
production:

- **Data quality gate that doesn't just log and move on** — bad rows
  (missing fields, invalid values, broken referential integrity, exact
  duplicates) are quarantined to a separate table instead of silently
  dropped or silently loaded, and a circuit breaker aborts the run if more
  than half a batch fails validation.
- **Idempotent loads** — reruns of the same batch don't create duplicate
  rows in the warehouse (`MERGE`/upsert on `order_id`).
- **Resilient extraction** — the API-based extract falls back to a local
  fixture with a loud warning log if the upstream API is unreachable,
  instead of crashing the whole DAG.
- **Swappable targets** — `LOAD_TARGET=local` runs the entire pipeline
  against local parquet + SQLite with zero cloud credentials, so it's
  fully runnable and testable in CI. `LOAD_TARGET=s3` / `snowflake` flips
  it to the real thing with no code changes.
- **Tested** — 6 pytest tests cover extraction, validation, transform
  correctness, and load idempotency, run automatically in CI on every push.

## Architecture

```
 ┌──────────────┐     ┌────────────────────┐
 │ orders.csv   │     │ product catalog API │
 │ (source sys) │     │ (fakestoreapi.com)   │
 └──────┬───────┘     └──────────┬──────────┘
        │  extract               │  extract (w/ fixture fallback)
        ▼                        ▼
 ┌─────────────────────────────────────────┐
 │              VALIDATE                    │
 │  missing fields · bad qty/price ·        │
 │  unknown SKU refs · duplicate order_id   │
 └───────────────┬───────────────┬──────────┘
                  │ clean          │ flagged
                  ▼                ▼
         ┌────────────────┐  ┌─────────────────┐
         │   TRANSFORM      │  │   (pass through) │
         │  join + enrich   │  │                  │
         │  derive fields   │  │                  │
         └────────┬─────────┘  └────────┬─────────┘
                    │                     │
                    ▼                     ▼
           ┌─────────────┐       ┌───────────────────┐
           │  Stage → S3  │       │ quarantine_orders  │
           └──────┬───────┘       └────────────────────┘
                    ▼
           ┌─────────────────┐
           │ MERGE → Snowflake │
           │   fct_orders       │
           └─────────────────────┘
```

Orchestrated as a daily Airflow DAG (`dags/batch_etl_orders_dag.py`) using
the TaskFlow API, with retries, failure email alerting, and a circuit
breaker on data quality.

## Project structure

```
dags/batch_etl_orders_dag.py   Airflow DAG — orchestrates the stages below
src/extract/                    CSV + API extractors (API has fixture fallback)
src/validate/                   Data quality checks → ValidationReport
src/transform/                  Clean, enrich, quarantine bad rows
src/load/                       Stage to S3, merge into Snowflake (+ local modes)
tests/                          pytest suite covering the full pipeline
data/sample/                    Sample source data (seeded with real DQ issues)
run_local_demo.py               Run the whole pipeline once, no Airflow needed
docker-compose.yml              Minimal local Airflow stack
```

## Run it in 30 seconds (no Docker, no cloud creds)

```bash
pip install -r requirements-dev.txt
python run_local_demo.py
```

This runs the real pipeline — extract, validate, transform, stage, load —
against the bundled sample data (which is deliberately seeded with a
missing email, a negative quantity, a zero-price row, an unknown SKU, and a
duplicate order) and prints a validation report plus the resulting fact
table. Output lands in `data/staged/` and `data/warehouse.db` (SQLite,
standing in for Snowflake).

## Run it with Airflow (Docker)

```bash
docker compose up airflow-init   # one-time setup
docker compose up
```

Then open http://localhost:8080 (`admin` / `admin`), unpause
`batch_etl_orders`, and trigger it. Task logs show the validation report,
row counts staged, and rows loaded/quarantined at each step.

## Running against real AWS + Snowflake

Copy `.env.example` to `.env`, fill in your credentials, and set
`LOAD_TARGET=s3` (stages to S3) or `LOAD_TARGET=snowflake` (merges into
Snowflake — set both to point at the real infra). No code changes needed;
the swap is entirely env-driven (see `src/load/load_s3.py` and
`src/load/load_snowflake.py`).

## Tests

```bash
pytest tests/ -v --cov=src
```

Runs automatically via GitHub Actions on every push (`.github/workflows/ci.yml`).

## Tech stack

Python · Apache Airflow (TaskFlow API) · pandas · boto3 (S3) ·
snowflake-connector-python · pytest · ruff · Docker Compose · GitHub Actions
