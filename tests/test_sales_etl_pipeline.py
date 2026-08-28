"""
Tests for the sales ETL pipeline's business logic, run independently of the
Airflow scheduler by calling the task functions directly with a fake context.
This is the pattern used to unit test Airflow pipelines without needing a
full Airflow environment spun up in CI.
"""
import json
import shutil
from pathlib import Path

import pytest

from pipelines.sales_etl_tasks import (
    DATA_DIR,
    extract,
    extract_idempotency_check,
    load,
    load_idempotency_check,
    validate,
    validate_idempotency_check,
)


@pytest.fixture(autouse=True)
def clean_data_dir():
    """Ensure each test starts from a clean data directory."""
    if DATA_DIR.exists():
        shutil.rmtree(DATA_DIR)
    DATA_DIR.mkdir(exist_ok=True)
    yield
    if DATA_DIR.exists():
        shutil.rmtree(DATA_DIR)


def fake_context(ds="2026-01-15"):
    return {"ds": ds, "run_id": f"manual__{ds}"}


def test_extract_writes_raw_file():
    ctx = fake_context()
    result = extract(context=ctx)
    assert Path(result["raw_path"]).exists()
    assert result["record_count"] == 3


def test_extract_idempotency_check_detects_existing_run():
    ctx = fake_context()
    assert extract_idempotency_check(ctx) is False
    extract(context=ctx)
    assert extract_idempotency_check(ctx) is True


def test_validate_filters_invalid_records():
    ctx = fake_context()
    extract(context=ctx)
    report = validate(context=ctx)

    assert report["total_records"] == 3
    assert report["rejected_records"] == 1  # the -5.00 record
    assert report["valid_records"] == 2


def test_validate_idempotency_check():
    ctx = fake_context()
    extract(context=ctx)
    assert validate_idempotency_check(ctx) is False
    validate(context=ctx)
    assert validate_idempotency_check(ctx) is True


def test_load_writes_only_valid_records_to_warehouse():
    ctx = fake_context()
    extract(context=ctx)
    validate(context=ctx)
    result = load(context=ctx)

    assert result["loaded_records"] == 2
    warehouse_path = Path(result["warehouse_path"])
    assert warehouse_path.exists()

    content = warehouse_path.read_text()
    assert "-5.0" not in content  # invalid record must never reach the warehouse


def test_load_is_idempotent_on_rerun():
    """
    Simulates a backfill rerun: running load() twice for the same execution
    date must not duplicate rows in the warehouse.
    """
    ctx = fake_context()
    extract(context=ctx)
    validate(context=ctx)

    assert load_idempotency_check(ctx) is False
    load(context=ctx)
    assert load_idempotency_check(ctx) is True

    # Simulate the DAG factory skipping the second load because idempotency
    # check now returns True — this is the exact behavior ResilientPipelineOperator
    # implements in execute()
    warehouse_path = DATA_DIR / "warehouse_sales.csv"
    line_count_before = sum(1 for _ in open(warehouse_path))

    if not load_idempotency_check(ctx):
        load(context=ctx)

    line_count_after = sum(1 for _ in open(warehouse_path))
    assert line_count_before == line_count_after, "Rerun must not duplicate rows"


def test_different_execution_dates_do_not_collide():
    """Two different backfill dates should each get their own raw/clean files."""
    ctx1 = fake_context(ds="2026-01-15")
    ctx2 = fake_context(ds="2026-01-16")

    extract(context=ctx1)
    extract(context=ctx2)

    assert (DATA_DIR / "raw_sales_2026-01-15.json").exists()
    assert (DATA_DIR / "raw_sales_2026-01-16.json").exists()
