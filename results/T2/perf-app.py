#!/usr/bin/env python3
"""Render the T2 perf SparkApplication from the live batch-gold template (fixed shape, Hive catalog, own image tag).
usage: kubectl get scheduledsparkapplication batch-gold -o json | perf-app.py NAME IMAGE INSTANCES CORES MEM OVH -- ARGS"""
import json, sys
name, image, n, cores, mem, ovh, *rest = sys.argv[1:]
args = rest[1:] if rest and rest[0] == "--" else rest
src = json.load(sys.stdin)
spec = src["spec"]["template"]
spec["image"] = image
spec["arguments"] = args
conf = {k: v for k, v in spec.get("sparkConf", {}).items() if "dynamicAllocation" not in k}
import os
if os.environ.get("HIVE", "1") == "1":
  conf.update({
    "spark.dynamicAllocation.enabled": "false",
    "spark.sql.catalogImplementation": "hive",
    "spark.hadoop.hive.metastore.uris": "thrift://hive-metastore.storage:9083",
    # silver.trades_bucketed was created by batch-silver under this warehouse dir
    "spark.sql.warehouse.dir": "hdfs://hdfs-namenode.storage:8020/user/spark/warehouse",
  })
spec["sparkConf"] = conf
spec["executor"].update(instances=int(n), cores=int(cores), coreLimit=str(cores), memory=mem, memoryOverhead=ovh)
spec["restartPolicy"] = {"type": "Never"}
spec.pop("timeToLiveSeconds", None)
labels = dict(src["metadata"].get("labels", {}), **{"cryptopipe.io/experiment": os.environ.get("EXPERIMENT", "t2")})
print(json.dumps({"apiVersion": src["apiVersion"], "kind": "SparkApplication",
                  "metadata": {"name": name, "namespace": "spark", "labels": labels}, "spec": spec}))
