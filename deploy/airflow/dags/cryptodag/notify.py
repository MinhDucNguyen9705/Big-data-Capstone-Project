"""DAG outcome -> Pushgateway -> Prometheus (alert CryptoDagFailed in deploy/monitoring/alerts.yaml)."""

from __future__ import annotations

import os
import time
import urllib.request


def push_outcome(dag_id: str, success: bool) -> None:
    body = f"# TYPE crypto_dag_success gauge\ncrypto_dag_success {int(success)}\n"
    if success:
        body += "# TYPE crypto_dag_last_success_timestamp_seconds gauge\n"
        body += f"crypto_dag_last_success_timestamp_seconds {time.time():.0f}\n"
    base = os.environ.get("PUSHGATEWAY_URL", "http://batch-metrics.monitoring:9091")
    request = urllib.request.Request(  # POST keeps the last success time when a run fails
        f"{base}/metrics/job/airflow/dag/{dag_id}", data=body.encode(), method="POST"
    )
    try:
        urllib.request.urlopen(request, timeout=10).close()
    except OSError as exc:  # monitoring is optional: never fail a DAG over it
        print(f"could not push the DAG outcome: {exc}")


def on_success(context) -> None:
    push_outcome(context["dag"].dag_id, True)


def on_failure(context) -> None:
    push_outcome(context["dag"].dag_id, False)


CALLBACKS = {"on_success_callback": on_success, "on_failure_callback": on_failure}
