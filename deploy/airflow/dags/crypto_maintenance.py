"""Keep the Iceberg tables small and fast: merge small files, expire old snapshots, drop orphan files."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag
from cryptodag.notify import CALLBACKS
from cryptodag.spark import CryptoSparkOperator


@dag(
    schedule="0 3 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["crypto", "maintenance"],
    **CALLBACKS,
)
def iceberg_maintenance():
    CryptoSparkOperator(
        task_id="maintain",
        name="iceberg-maintenance",
        template="batch-silver",
        job_file="iceberg_maintenance.py",
        # Orphan files: Sundays only, it lists every folder of the warehouse.
        arguments=["--orphans", "{{ 'yes' if dag_run.run_after.weekday() == 6 else 'no' }}"],
        priority_weight=10,
    )


iceberg_maintenance()
