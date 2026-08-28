"""
sales_etl_pipeline.py
----------------------
Airflow DAG definition. This file is intentionally thin: it only wires
together task functions defined in pipelines/sales_etl_tasks.py using the
DAG factory. Business logic lives outside this file on purpose, so it can be
unit tested without requiring Airflow to be installed (see tests/).
"""
from datetime import datetime

from dags.dag_factory import build_pipeline_dag
from pipelines.sales_etl_tasks import PIPELINE_STEPS

dag = build_pipeline_dag(
    dag_id="sales_etl_pipeline",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    description="Daily sales ETL: extract -> validate -> load, backfill-safe.",
    steps=PIPELINE_STEPS,
)
