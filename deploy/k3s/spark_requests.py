#!/usr/bin/env python3
"""Lower the CPU requests of SparkApplications and place some executors for PROFILE=k3s (owner A, T7/T9).
Used by lib.sh (k_apply_workloads):

    kubectl apply --dry-run=client -o json -f deploy/spark/stream-bronze.yaml \\
      | python3 deploy/k3s/spark_requests.py | kubectl apply -f -

Why: on kind every node advertises all of the host's CPUs, so the 4 streams (8 pods at 1 CPU each) and a batch job
fit on one 8-vCPU VM. On real nodes requests are bounded by real cores: the streams alone would take 8 of the 12
vCPUs of the K3s cluster while they use about 5.6 cores in total (kubectl top, 2026-12-23).

Reads one object or a List as JSON on stdin and writes JSON. For every SparkApplication (its spec) and
ScheduledSparkApplication (its spec.template) it sets driver.coreRequest and executor.coreRequest (default 500m;
K3S_CORE_REQUEST or --request to change) unless the manifest sets them. `cores` (task slots per executor) is kept,
and the CPU limit is not set, so a pod can still use a whole core when the node has it free.

Executor placement (T9, T12): K3S_EXECUTOR_HOSTS (or --executor-hosts) lists `<app>=<node>` pairs, space or comma
separated; each named SparkApplication gets executor.nodeSelector kubernetes.io/hostname=<node>, unless the manifest
sets an executor nodeSelector. Default: stream-ohlcv on crypto-k3s-2, stream-market and stream-alerts on
crypto-k3s-3 (the K3S_AGENTS defaults of up.sh); an empty value places nothing. Why: Trino, Airflow, the API and the
web app all land on crypto-vm, and with every stream executor there too the 3g + 4g batch-gold executor fit no node
and stayed Pending (2026-12-25). Moving two stream executors (2.2 GiB each) freed room for it on crypto-vm; after
the stream-ohlcv driver got 512m more (T12) it was 300 Mi short again, so stream-alerts' executor (2.5 GiB) moves
too. The small hosts carry the PreferNoSchedule taint, so without a nodeSelector the scheduler keeps putting the
executors on crypto-vm.
Other objects pass through unchanged. Standard library only (runs with the system python3).
"""

from __future__ import annotations

import argparse
import json
import os
import sys

SPARK_KINDS = ("SparkApplication", "ScheduledSparkApplication")
# As in deploy/scaling/dynamic_allocation.py: drop what the server owns from a live object.
SERVER_FIELDS = ("resourceVersion", "uid", "creationTimestamp", "generation", "managedFields", "selfLink")
DEFAULT_EXECUTOR_HOSTS = "stream-ohlcv=crypto-k3s-2 stream-market=crypto-k3s-3 stream-alerts=crypto-k3s-3"
HOSTNAME_LABEL = "kubernetes.io/hostname"


def parse_hosts(value: str) -> dict[str, str]:
    """`a=n1 b=n2` or `a=n1,b=n2` -> {a: n1, b: n2}."""
    hosts = {}
    for pair in value.replace(",", " ").split():
        app, sep, node = pair.partition("=")
        if not (sep and app and node):
            raise ValueError(f"executor host {pair!r} is not <app>=<node>")
        hosts[app] = node
    return hosts


def clean(obj: dict) -> dict:
    meta = obj.get("metadata", {})
    for field in SERVER_FIELDS:
        meta.pop(field, None)
    meta.get("annotations", {}).pop("kubectl.kubernetes.io/last-applied-configuration", None)
    obj.pop("status", None)
    return obj


def patch_spec(spec: dict, request: str) -> None:
    for role in ("driver", "executor"):
        spec.setdefault(role, {}).setdefault("coreRequest", request)


def place_executor(spec: dict, node: str) -> None:
    executor = spec.setdefault("executor", {})
    if not executor.get("nodeSelector"):
        executor["nodeSelector"] = {HOSTNAME_LABEL: node}


def patch(obj: dict, request: str, hosts: dict[str, str] | None = None) -> dict:
    if obj.get("kind") == "List":
        obj["items"] = [patch(item, request, hosts) for item in obj.get("items", [])]
        return obj
    if obj.get("kind") not in SPARK_KINDS:
        return obj
    clean(obj)
    spec = obj.setdefault("spec", {})
    target = spec.setdefault("template", {}) if obj["kind"] == "ScheduledSparkApplication" else spec
    patch_spec(target, request)
    node = (hosts or {}).get(obj.get("metadata", {}).get("name", ""))
    if node:
        place_executor(target, node)
    return obj


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--request", default=os.environ.get("K3S_CORE_REQUEST", "500m"))
    parser.add_argument("--executor-hosts", default=os.environ.get("K3S_EXECUTOR_HOSTS", DEFAULT_EXECUTOR_HOSTS))
    args = parser.parse_args(argv)
    json.dump(patch(json.load(sys.stdin), args.request, parse_hosts(args.executor_hosts)), sys.stdout)
    return 0


if __name__ == "__main__":
    sys.exit(main())
