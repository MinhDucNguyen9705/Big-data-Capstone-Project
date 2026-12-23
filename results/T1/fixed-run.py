#!/usr/bin/env python3
"""Render a one-off SparkApplication from the live batch-silver template with a fixed executor shape (no DA).
usage: kubectl get scheduledsparkapplication batch-silver -o json | fixed-run.py NAME INSTANCES CORES MEMORY OVERHEAD -- ARGS..."""
import json, sys
name, n, cores, mem, ovh, *rest = sys.argv[1:]
args = rest[1:] if rest and rest[0] == "--" else rest
src = json.load(sys.stdin)
spec = src["spec"]["template"]
spec["arguments"] = args
import os
if os.environ.get("IMAGE"): spec["image"] = os.environ["IMAGE"]
spec["sparkConf"] = {k: v for k, v in spec.get("sparkConf", {}).items() if "dynamicAllocation" not in k}
spec["sparkConf"]["spark.dynamicAllocation.enabled"] = "false"
if os.environ.get("SHUFFLE"): spec["sparkConf"]["spark.sql.shuffle.partitions"] = os.environ["SHUFFLE"]
spec["executor"].update(instances=int(n), cores=int(cores), coreLimit=str(cores), memory=mem, memoryOverhead=ovh)
spec["restartPolicy"] = {"type": "Never"}
spec.pop("timeToLiveSeconds", None)
labels = dict(src["metadata"].get("labels", {}), **{"cryptopipe.io/experiment": "t1"})
print(json.dumps({"apiVersion": src["apiVersion"], "kind": "SparkApplication",
                  "metadata": {"name": name, "namespace": "spark", "labels": labels}, "spec": spec}))
