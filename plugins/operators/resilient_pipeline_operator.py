"""
ResilientPipelineOperator
--------------------------
A reusable Airflow operator that wraps any Python callable with:
  - Configurable retry + exponential backoff
  - Structured logging for each attempt
  - Failure alert hook (Slack/email pluggable via callback)
  - Idempotency check hook, so reruns/backfills don't duplicate side effects

This is the base building block used across every DAG in this repo so that
pipeline authors don't have to re-implement retry/alerting logic per task.
"""
from __future__ import annotations

import logging
import time
from typing import Callable, Optional

from airflow.models import BaseOperator
from airflow.utils.context import Context

logger = logging.getLogger(__name__)


class PipelineTaskError(Exception):
    """Raised when a wrapped callable fails after exhausting retries."""


class ResilientPipelineOperator(BaseOperator):
    """
    Parameters
    ----------
    python_callable : Callable
        The unit of work to execute. Receives (context, **op_kwargs).
    idempotency_check : Optional[Callable]
        Optional callable that returns True if this task's work has already
        been completed for the given execution context (used on backfills/
        reruns to avoid duplicate writes).
    max_retries : int
        Number of attempts before raising PipelineTaskError.
    backoff_seconds : int
        Base delay between attempts; doubles each retry (exponential backoff).
    on_failure_alert : Optional[Callable]
        Called with (context, exception) only after all retries are exhausted.
    """

    template_fields = ("op_kwargs",)

    def __init__(
        self,
        python_callable: Callable,
        idempotency_check: Optional[Callable] = None,
        max_retries: int = 3,
        backoff_seconds: int = 30,
        on_failure_alert: Optional[Callable] = None,
        op_kwargs: Optional[dict] = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.python_callable = python_callable
        self.idempotency_check = idempotency_check
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self.on_failure_alert = on_failure_alert
        self.op_kwargs = op_kwargs or {}

    def execute(self, context: Context):
        run_id = context["run_id"]

        if self.idempotency_check and self.idempotency_check(context):
            logger.info(
                "Idempotency check passed: work for run_id=%s already complete. Skipping.",
                run_id,
            )
            return {"status": "skipped_already_complete", "run_id": run_id}

        last_exception = None
        for attempt in range(1, self.max_retries + 1):
            try:
                logger.info(
                    "Attempt %s/%s for task=%s run_id=%s",
                    attempt, self.max_retries, self.task_id, run_id,
                )
                result = self.python_callable(context=context, **self.op_kwargs)
                logger.info("Task %s succeeded on attempt %s", self.task_id, attempt)
                return result
            except Exception as exc:  # noqa: BLE001 - intentional broad catch, retried below
                last_exception = exc
                logger.warning(
                    "Attempt %s/%s failed for task=%s: %s",
                    attempt, self.max_retries, self.task_id, exc,
                )
                if attempt < self.max_retries:
                    sleep_for = self.backoff_seconds * (2 ** (attempt - 1))
                    logger.info("Backing off for %ss before retrying", sleep_for)
                    time.sleep(sleep_for)

        # All retries exhausted
        if self.on_failure_alert:
            try:
                self.on_failure_alert(context, last_exception)
            except Exception as alert_exc:  # noqa: BLE001
                logger.error("Failure alert callback itself raised: %s", alert_exc)

        raise PipelineTaskError(
            f"Task {self.task_id} failed after {self.max_retries} attempts. "
            f"Last error: {last_exception}"
        )
