"""
dag_factory.py
--------------
A reusable DAG factory: given a small config dict, generates a fully-formed
Airflow DAG with consistent defaults for retries, backfill safety, SLA
alerting, and task dependency wiring.

Why this exists
---------------
On real teams, most ETL DAGs share ~90% of the same boilerplate (default_args,
retry policy, alerting, catchup rules). Copy-pasting that per DAG causes drift
and inconsistent reliability behavior across a data platform. This factory
centralizes it so every new pipeline inherits the same operational guarantees
by default, and only the pipeline-specific steps need to be written.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import Callable, List, Optional

from airflow import DAG

from plugins.operators.resilient_pipeline_operator import ResilientPipelineOperator


def default_failure_alert(context, exception) -> None:
    """
    Placeholder alert hook. In production this posts to Slack/PagerDuty/email.
    Kept dependency-free here so the repo runs without external services
    configured, swap this out via the `on_failure_alert` param per task.
    """
    dag_id = context.get("dag").dag_id if context.get("dag") else "unknown_dag"
    task_id = context.get("task_instance").task_id if context.get("task_instance") else "unknown_task"
    print(f"[ALERT] Pipeline failure — dag={dag_id} task={task_id} error={exception}")


def build_pipeline_dag(
    dag_id: str,
    schedule: Optional[str],
    start_date: datetime,
    steps: List[dict],
    max_retries: int = 3,
    backoff_seconds: int = 30,
    catchup: bool = True,
    description: str = "",
) -> DAG:
    """
    Build a DAG from a declarative list of steps.

    Parameters
    ----------
    steps : List[dict]
        Each dict describes one task:
            {
                "task_id": str,
                "python_callable": Callable,
                "idempotency_check": Optional[Callable],
                "upstream": Optional[List[str]]  # task_ids this step depends on
            }
    catchup : bool
        True enables backfill: Airflow will schedule all missed intervals
        between start_date and now on deploy, this repo's operators are
        written to be backfill-safe via idempotency_check hooks.
    """
    default_args = {
        "owner": "data-engineering",
        "retries": 0,  # retries are handled inside ResilientPipelineOperator, not Airflow's own retry loop
        "retry_delay": timedelta(seconds=backoff_seconds),
        "start_date": start_date,
    }

    dag = DAG(
        dag_id=dag_id,
        schedule_interval=schedule,
        default_args=default_args,
        catchup=catchup,
        description=description,
        tags=["portfolio", "resilient-pipeline"],
    )

    task_map = {}
    with dag:
        for step in steps:
            task = ResilientPipelineOperator(
                task_id=step["task_id"],
                python_callable=step["python_callable"],
                idempotency_check=step.get("idempotency_check"),
                op_kwargs=step.get("op_kwargs", {}),
                max_retries=max_retries,
                backoff_seconds=backoff_seconds,
                on_failure_alert=step.get("on_failure_alert", default_failure_alert),
            )
            task_map[step["task_id"]] = task

        # Wire dependencies after all tasks exist
        for step in steps:
            for upstream_id in step.get("upstream", []):
                task_map[upstream_id] >> task_map[step["task_id"]]

    return dag
