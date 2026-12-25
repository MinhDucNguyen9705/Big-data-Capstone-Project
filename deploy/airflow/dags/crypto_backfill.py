"""Load history with one click: Binance archive -> bronze -> silver -> checks, in chunks, then gold once.

Every step replaces whole days, so any chunk, or the whole run, can be repeated safely. To repeat only what failed,
clear the failed task in the UI.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
import yaml
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import Param, dag, get_current_context, task, task_group
from cryptodag.notify import CALLBACKS
from cryptodag.plan import SYMBOLS, plan_chunks
from cryptodag.spark import CryptoSparkOperator

DOWNLOAD_JOB = "/opt/airflow/specs/archive-download-job.yaml"
SPARK_SIZE = {  # measured: 3 days of 10 symbols (39M trades) take about 4 min to load and 8 min for silver
    "sparkConf": {"spark.sql.shuffle.partitions": "16"},
    "driver": {"memory": "1g"},
    "executor": {"instances": 2, "cores": 3, "coreLimit": "3", "memory": "5g", "memoryOverhead": "1g"},
}


class ArchiveDownloadOperator(KubernetesPodOperator):
    """The pod of deploy/spark/backfill/archive-download-job.yaml with other values for its variables."""

    template_fields = (*KubernetesPodOperator.template_fields, "variables")

    def __init__(self, *, variables: dict[str, str], **kwargs) -> None:
        super().__init__(
            namespace="spark",
            in_cluster=True,
            base_container_name="put",
            startup_timeout_seconds=3600,  # the download itself runs in an init container
            on_finish_action="delete_succeeded_pod",
            **kwargs,
        )
        self.variables = variables

    def execute(self, context):
        with open(DOWNLOAD_JOB) as f:
            template = yaml.safe_load(f)["spec"]["template"]
        for container in template["spec"]["initContainers"] + template["spec"]["containers"]:
            for variable in container.get("env", []):
                if variable["name"] in self.variables:
                    variable["value"] = self.variables[variable["name"]]
        self.pod_template_dict = {"apiVersion": "v1", "kind": "Pod", **template}
        return super().execute(context)


@dag(
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    params={
        "kind": Param("trades", enum=["trades", "klines"], description="klines: whole months, up to yesterday"),
        "start": Param("2025-09-01", type="string", format="date"),
        "end": Param("2025-09-30", type="string", format="date"),
        "symbols": Param(SYMBOLS, type="string", description="Binance symbols, comma separated"),
        "build_gold": Param(True, type="boolean", description="Rebuild gold for the loaded days at the end"),
    },
    tags=["crypto", "backfill"],
    **CALLBACKS,
)
def backfill():
    @task
    def plan() -> list[dict[str, str]]:
        params = get_current_context()["params"]
        chunks = plan_chunks(params["kind"], params["start"], params["end"])
        print(f"{len(chunks)} chunks:", *(f"{c['start']}..{c['end']}" for c in chunks), sep="\n  ")
        return chunks

    @task(multiple_outputs=True)
    def select(chunk: dict[str, str]) -> dict[str, str]:
        return chunk

    @task_group
    def chunk(chunk: dict[str, str]):
        part = select(chunk)
        download = ArchiveDownloadOperator(
            task_id="download",
            variables={
                "SYMBOLS": "{{ params.symbols }}",
                "KIND": "{{ params.kind }}",
                "START": part["start"],
                "END": part["end"],
            },
            max_active_tis_per_dagrun=2,
        )
        load = CryptoSparkOperator(
            task_id="load",
            name="backfill-load",
            template="batch-silver",
            job_file="batch_load_archive.py",
            arguments=["--kind", "{{ params.kind }}", "--periods", part["periods"]],
            spec_overrides=SPARK_SIZE,
        )
        silver = CryptoSparkOperator(
            task_id="silver",
            name="backfill-silver",
            template="batch-silver",
            arguments=["--kind", "{{ params.kind }}", "--dates", part["dates"], "--no-bucketed"],
            spec_overrides=SPARK_SIZE,
            priority_weight=5,  # finish a chunk before loading the next one
        )

        @task(retries=2)
        def check(dates: str) -> None:
            from cryptodag.checks import backfill_checks, run_checks

            params = get_current_context()["params"]
            symbols = len([s for s in params["symbols"].split(",") if s])
            run_checks(backfill_checks(params["kind"], dates.split(","), symbols))

        download >> load >> silver >> check(part["dates"])

    @task.short_circuit
    def wants_gold() -> bool:
        return bool(get_current_context()["params"]["build_gold"])

    # Indicators need the whole price history, not only the loaded days: rebuild them all, once.
    gold = CryptoSparkOperator(
        task_id="gold", name="backfill-gold", template="batch-gold", arguments=["--stage", "indicators"]
    )
    chunk.expand(chunk=plan()) >> wants_gold() >> gold


backfill()
