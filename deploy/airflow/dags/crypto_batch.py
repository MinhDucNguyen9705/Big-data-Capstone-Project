"""The regular batch layer: silver every hour, gold and everything built on it every night (UTC)."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task
from cryptodag.notify import CALLBACKS
from cryptodag.spark import CryptoSparkOperator

START = pendulum.datetime(2025, 1, 1, tz="UTC")
DEFAULTS = {"retries": 1, "retry_delay": timedelta(minutes=2)}


@task(retries=2, retry_delay=timedelta(minutes=1))
def check_silver() -> None:
    from cryptodag.checks import hourly_checks, run_checks

    run_checks(hourly_checks())


@dag(
    schedule="20 * * * *",
    start_date=START,
    catchup=False,  # every run rebuilds today and yesterday: a missed hour needs no run of its own
    max_active_runs=1,
    default_args=DEFAULTS,
    tags=["crypto", "batch"],
    **CALLBACKS,
)
def silver_hourly():
    """bronze -> silver for today and yesterday, then the quality checks."""
    # Runs ahead of a backfill when both wait for the pool.
    CryptoSparkOperator(task_id="silver", template="batch-silver", priority_weight=100) >> check_silver()


@dag(
    schedule="30 0 * * *",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULTS,
    tags=["crypto", "batch"],
    **CALLBACKS,
)
def gold_nightly():
    """Final silver of yesterday -> gold -> statistics, ML and graph. A failed check stops the chain."""

    def spark(task_id: str, template: str) -> CryptoSparkOperator:
        return CryptoSparkOperator(task_id=task_id, template=template, priority_weight=50)

    gold = spark("gold", "batch-gold")
    spark("silver", "batch-silver") >> check_silver() >> gold
    gold >> [spark("stats", "batch-stats"), spark("ml", "batch-ml"), spark("graph", "batch-graph")]


silver_hourly()
gold_nightly()
