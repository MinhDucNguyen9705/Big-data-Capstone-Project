#!/usr/bin/env python3
"""Lower the CPU requests of SparkApplications for PROFILE=k3s (owner A, T7). Used by lib.sh (k_apply_workloads):

    kubectl apply --dry-run=client -o json -f deploy/spark/stream-bronze.yaml \\
      | python3 deploy/k3s/spark_requests.py | kubectl apply -f -

Why: on kind every node advertises all of the host's CPUs, so the 4 streams (8 pods at 1 CPU each) and a batch job
fit on one 8-vCPU VM. On real nodes requests are bounded by real cores: the streams alone would take 8 of the 12
vCPUs of the K3s cluster while they use about 5.6 cores in total (kubectl top, 2026-12-23).

Reads one object or a List as JSON on stdin and writes JSON. For every SparkApplication (its spec) and
ScheduledSparkApplication (its spec.template) it sets driver.coreRequest and executor.coreRequest (default 500m;
K3S_CORE_REQUEST or --request to change) unless the manifest sets them. `cores` (task slots per executor) is kept,
and the CPU limit is not set, so a pod can still use a whole core when the node has it free.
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


def patch(obj: dict, request: str) -> dict:
    if obj.get("kind") == "List":
        obj["items"] = [patch(item, request) for item in obj.get("items", [])]
        return obj
    if obj.get("kind") not in SPARK_KINDS:
        return obj
    clean(obj)
    spec = obj.setdefault("spec", {})
    patch_spec(spec.setdefault("template", {}) if obj["kind"] == "ScheduledSparkApplication" else spec, request)
    return obj


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--request", default=os.environ.get("K3S_CORE_REQUEST", "500m"))
    args = parser.parse_args(argv)
    json.dump(patch(json.load(sys.stdin), args.request), sys.stdout)
    return 0


if __name__ == "__main__":
    sys.exit(main())
