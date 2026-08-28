"""
sales_etl_pipeline.py
----------------------
Example pipeline built on top of dag_factory: extracts daily sales records
from a source (CSV/API stand-in), validates them, and loads them into a
Postgres warehouse table, idempotently and safely on backfills.

This demonstrates the pattern a real production pipeline would follow:
extract -> validate -> load, each step wrapped for retries and each step
checking whether its output already exists before re-doing work.
"""
from __future__ import annotations

import csv
import json
import os
from datetime import datetime, timezone
from pathlib import Path

DATA_DIR = Path(__file__).parent.parent / "data"
DATA_DIR.mkdir(exist_ok=True)


def extract(context, **kwargs):
    """Simulates pulling daily sales data from a source system."""
    execution_date = context["ds"]  # YYYY-MM-DD
    raw_path = DATA_DIR / f"raw_sales_{execution_date}.json"

    # Simulated source data — in production this calls an API or reads from S3/SFTP
    simulated_records = [
        {"order_id": f"{execution_date}-001", "amount": 129.99, "region": "US-DFW"},
        {"order_id": f"{execution_date}-002", "amount": 54.50, "region": "US-NYC"},
        {"order_id": f"{execution_date}-003", "amount": -5.00, "region": "US-DFW"},  # intentionally invalid
    ]
    raw_path.write_text(json.dumps(simulated_records))
    return {"raw_path": str(raw_path), "record_count": len(simulated_records)}


def extract_idempotency_check(context) -> bool:
    execution_date = context["ds"]
    return (DATA_DIR / f"raw_sales_{execution_date}.json").exists()


def validate(context, **kwargs):
    """Filters out invalid records (negative amounts) and logs a data-quality report."""
    execution_date = context["ds"]
    raw_path = DATA_DIR / f"raw_sales_{execution_date}.json"
    clean_path = DATA_DIR / f"clean_sales_{execution_date}.json"

    records = json.loads(raw_path.read_text())
    valid = [r for r in records if r["amount"] > 0]
    invalid_count = len(records) - len(valid)

    clean_path.write_text(json.dumps(valid))

    quality_report = {
        "execution_date": execution_date,
        "total_records": len(records),
        "valid_records": len(valid),
        "rejected_records": invalid_count,
    }
    (DATA_DIR / f"quality_report_{execution_date}.json").write_text(json.dumps(quality_report))
    print(f"[DATA QUALITY] {quality_report}")
    return quality_report


def validate_idempotency_check(context) -> bool:
    execution_date = context["ds"]
    return (DATA_DIR / f"clean_sales_{execution_date}.json").exists()


def load(context, **kwargs):
    """Writes clean records to the warehouse table (CSV stand-in for Postgres COPY)."""
    execution_date = context["ds"]
    clean_path = DATA_DIR / f"clean_sales_{execution_date}.json"
    warehouse_path = DATA_DIR / "warehouse_sales.csv"

    records = json.loads(clean_path.read_text())

    file_exists = warehouse_path.exists()
    with open(warehouse_path, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["order_id", "amount", "region", "loaded_at"])
        if not file_exists:
            writer.writeheader()
        for r in records:
            r["loaded_at"] = datetime.now(timezone.utc).isoformat()
            writer.writerow(r)

    return {"loaded_records": len(records), "warehouse_path": str(warehouse_path)}


def load_idempotency_check(context) -> bool:
    """
    Checks the warehouse for rows already loaded for this execution_date,
    preventing duplicate inserts if this task is retried or backfilled.
    """
    execution_date = context["ds"]
    warehouse_path = DATA_DIR / "warehouse_sales.csv"
    if not warehouse_path.exists():
        return False
    with open(warehouse_path) as f:
        return any(execution_date in line for line in f)


PIPELINE_STEPS = [
    {
        "task_id": "extract_sales",
        "python_callable": extract,
        "idempotency_check": extract_idempotency_check,
    },
    {
        "task_id": "validate_sales",
        "python_callable": validate,
        "idempotency_check": validate_idempotency_check,
        "upstream": ["extract_sales"],
    },
    {
        "task_id": "load_sales",
        "python_callable": load,
        "idempotency_check": load_idempotency_check,
        "upstream": ["validate_sales"],
    },
]
