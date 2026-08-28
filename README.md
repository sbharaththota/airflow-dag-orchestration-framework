# Airflow DAG Orchestration Framework

A reusable pattern for building **backfill-safe, retry-resilient** Airflow
pipelines, built as a portfolio project to demonstrate orchestration design
patterns used in production data engineering.

## What this demonstrates

- **A custom operator** (`ResilientPipelineOperator`) that wraps any Python
  callable with configurable retries, exponential backoff, and a pluggable
  failure-alert hook.
- **A DAG factory** (`build_pipeline_dag`) that generates a DAG from a small
  declarative config, so new pipelines inherit consistent retry/alerting
  behavior instead of copy-pasting boilerplate.
- **Idempotency checks on every task**, so re-running or backfilling a DAG
  never duplicates writes, this is the detail most tutorial-level Airflow
  projects skip, and the detail that actually matters in production.
- **Business logic fully decoupled from Airflow**, task functions live in
  `pipelines/` with zero Airflow imports, so they're unit-testable in any CI
  environment without installing the full Airflow package.

## Honest scope

This is a portfolio-scale example (a simulated daily sales ETL: extract →
validate → load), not a production system. What it's meant to show is the
**orchestration pattern**, retries, backoff, idempotency, alerting hooks,
clean separation of concerns, applied at a scale you can actually run and
read in one sitting.

## Project structure

```
airflow-dag-orchestration-framework/
├── dags/
│   ├── dag_factory.py          # Reusable DAG builder
│   └── sales_etl_pipeline.py   # Thin DAG wiring (Airflow-facing)
├── pipelines/
│   └── sales_etl_tasks.py      # Pure business logic, no Airflow dependency
├── plugins/operators/
│   └── resilient_pipeline_operator.py
├── tests/
│   └── test_sales_etl_pipeline.py   # 7 tests, run without Airflow installed
├── docker/
│   └── docker-compose.yml      # Spin up a local Airflow instance
└── .github/workflows/ci.yml    # Runs the test suite on every push
```

## Running the tests

No Airflow installation required:

```bash
pip install -r requirements-test.txt
pytest tests/ -v
```

```
7 passed in 0.02s
```

## Running the actual DAG locally

```bash
cd docker
docker compose up
```

Then visit `http://localhost:8080` (user: `admin`, password: `admin`) and
trigger `sales_etl_pipeline`.

## Key design decisions

**Why retries live inside the operator, not Airflow's built-in retry
mechanism.** Airflow's default retries re-run the entire task from scratch on
failure. `ResilientPipelineOperator` implements retry-with-backoff *inside*
`execute()`, which means retry state, attempt count, and backoff timing are
fully controllable and testable in isolation, without needing a live
scheduler.

**Why idempotency checks are a first-class concept, not an afterthought.**
Backfills are one of the most common causes of production data incidents:
duplicate rows, double-charged records, doubled counts. Every task here
checks whether its work is already done before doing it again.

**Why business logic never imports Airflow.** Task functions in `pipelines/`
take a plain `context` dict and return a plain result, they don't know
Airflow exists. This is what makes 7 tests run in 0.02 seconds with zero
Airflow installed, and it's the same pattern that lets a team swap
orchestrators (Airflow → Dagster → Prefect) without rewriting business logic.

## Stack

Python · Apache Airflow · pytest · Docker · GitHub Actions CI
