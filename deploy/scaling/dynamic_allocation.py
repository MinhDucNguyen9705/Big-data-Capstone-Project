#!/usr/bin/env python3
"""Add Spark dynamic allocation to batch SparkApplications (owner A, T1). Used by lib.sh when WITH_SCALING=1:

    kubectl apply --dry-run=client -o json -f deploy/spark/batch-silver.yaml \\
      | python3 deploy/scaling/dynamic_allocation.py --min 1 --max 4 \\
      | kubectl apply -f -

Reads one object or a List as JSON on stdin and writes JSON. For every SparkApplication (its spec) and
ScheduledSparkApplication (its spec.template) it sets:

  * spark.dynamicAllocation.enabled=true with shuffle tracking (Kubernetes has no external shuffle service, so
    executors holding shuffle files are kept until the files are no longer needed)
  * min/max/initial executors, executorIdleTimeout and schedulerBacklogTimeout
  * executor.instances = min, so the operator starts the same number the allocator starts from

Everything else passes through unchanged. The manifests in the repo stay static: without WITH_SCALING=1 a plain
`kubectl apply` of the same file removes these keys again (they are part of the last-applied configuration).
Standard library only (runs with the system python3).
"""

from __future__ import annotations

import argparse
import json
import sys

SPARK_KINDS = ("SparkApplication", "ScheduledSparkApplication")
# `kubectl apply --dry-run=client -o json` of an existing object returns the live object: drop what the server owns,
# or it lands in the last-applied annotation and a later plain apply fails ("resourceVersion: must be specified").
SERVER_FIELDS = ("resourceVersion", "uid", "creationTimestamp", "generation", "managedFields", "selfLink")


def clean(obj: dict) -> dict:
    meta = obj.get("metadata", {})
    for field in SERVER_FIELDS:
        meta.pop(field, None)
    meta.get("annotations", {}).pop("kubectl.kubernetes.io/last-applied-configuration", None)
    obj.pop("status", None)
    return obj


def conf(args: argparse.Namespace) -> dict[str, str]:
    return {
        "spark.dynamicAllocation.enabled": "true",
        "spark.dynamicAllocation.shuffleTracking.enabled": "true",
        "spark.dynamicAllocation.minExecutors": str(args.min),
        "spark.dynamicAllocation.maxExecutors": str(args.max),
        "spark.dynamicAllocation.initialExecutors": str(args.min),
        "spark.dynamicAllocation.executorIdleTimeout": args.idle_timeout,
        "spark.dynamicAllocation.schedulerBacklogTimeout": args.backlog_timeout,
        # Executors that only hold shuffle files are released after this (default infinity = never scale in)
        "spark.dynamicAllocation.shuffleTracking.timeout": args.shuffle_timeout,
    }


def patch_spec(spec: dict, args: argparse.Namespace) -> None:
    spec.setdefault("sparkConf", {}).update(conf(args))
    spec.setdefault("executor", {})["instances"] = args.min


def transform(obj: dict, args: argparse.Namespace) -> dict:
    if obj.get("kind") == "List":
        obj["items"] = [transform(item, args) for item in obj.get("items", [])]
        return obj
    if obj.get("kind") == "SparkApplication":
        patch_spec(obj["spec"], args)
    elif obj.get("kind") == "ScheduledSparkApplication":
        patch_spec(obj["spec"]["template"], args)
    return clean(obj) if obj.get("kind") in SPARK_KINDS else obj


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--min", type=int, default=1, help="minExecutors (also initial and executor.instances)")
    parser.add_argument("--max", type=int, default=4, help="maxExecutors")
    parser.add_argument("--idle-timeout", default="30s", help="executorIdleTimeout")
    parser.add_argument("--backlog-timeout", default="5s", help="schedulerBacklogTimeout")
    parser.add_argument("--shuffle-timeout", default="120s", help="shuffleTracking.timeout")
    args = parser.parse_args(argv)
    if not 0 <= args.min <= args.max or args.max < 1:
        parser.error("need 0 <= --min <= --max and --max >= 1")
    json.dump(transform(json.load(sys.stdin), args), sys.stdout)
    return 0


if __name__ == "__main__":
    sys.exit(main())
