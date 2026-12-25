"""Run one of the project's Spark jobs from a DAG.

The job definition stays in one place: the ScheduledSparkApplications of deploy/spark/batch-*.yaml, as deployed.
With Airflow installed they are suspended and only serve as templates (memory, volumes, credentials added by
SECURE=1), exactly what `make batch-run` does by hand.
"""

from __future__ import annotations

import copy
from typing import Any

from airflow.providers.cncf.kubernetes.hooks.kubernetes import KubernetesHook
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator

NAMESPACE = "spark"
POOL = "spark_heavy"  # one slot: heavy jobs run one at a time and never write the same partition together
JOBS_DIR = "local:///opt/cryptopipe/jobs"


class CryptoSparkOperator(SparkKubernetesOperator):
    """`template`: a ScheduledSparkApplication in namespace spark. `arguments` replaces its arguments (templated),
    `job_file` its main file, `spec_overrides` is merged into its spec."""

    template_fields = (*SparkKubernetesOperator.template_fields, "arguments")

    def __init__(
        self,
        *,
        template: str,
        arguments: list[str] | None = None,
        job_file: str | None = None,
        spec_overrides: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        kwargs.setdefault("pool", POOL)
        super().__init__(
            namespace=NAMESPACE,
            name=kwargs.pop("name", template),
            in_cluster=True,
            startup_timeout_seconds=900,
            **kwargs,
        )
        self.template = template
        self.arguments = arguments
        self.job_file = job_file
        self.spec_overrides = spec_overrides or {}

    def execute(self, context):
        # Not self.hook: the parent builds it from template_spec, which only exists after this call.
        scheduled = KubernetesHook(in_cluster=True).get_custom_object(
            group="sparkoperator.k8s.io",
            version="v1beta2",
            plural="scheduledsparkapplications",
            name=self.template,
            namespace=NAMESPACE,
        )
        self.template_spec = build_application(
            scheduled, arguments=self.arguments, job_file=self.job_file, overrides=self.spec_overrides
        )
        print(f"{self.template}: {self.template_spec['spark']['spec'].get('arguments')}")
        return super().execute(context)


def build_application(
    scheduled: dict[str, Any],
    *,
    arguments: list[str] | None = None,
    job_file: str | None = None,
    overrides: dict[str, Any] | None = None,
) -> dict[str, Any]:
    spec = _merge(copy.deepcopy(scheduled["spec"]["template"]), overrides or {})
    # Airflow retries the task: a second retry layer in the operator would hide failures and double the attempts.
    spec["restartPolicy"] = {"type": "Never"}
    if arguments is not None:
        spec["arguments"] = [str(a) for a in arguments]
    if job_file:
        spec["mainApplicationFile"] = f"{JOBS_DIR}/{job_file}"
    return {
        "spark": {
            "apiVersion": scheduled["apiVersion"],
            "kind": "SparkApplication",
            "metadata": {
                "namespace": NAMESPACE,
                "labels": {**scheduled["metadata"].get("labels", {}), "cryptopipe.io/orchestrator": "airflow"},
            },
            "spec": spec,
        }
    }


def _merge(base: dict[str, Any], extra: dict[str, Any]) -> dict[str, Any]:
    for key, value in extra.items():
        base[key] = _merge(base.get(key) or {}, value) if isinstance(value, dict) else value
    return base
