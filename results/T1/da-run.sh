#!/usr/bin/env bash
# T1: one day of batch_silver with dynamic allocation (template from the live batch-silver schedule), executor
# pods watched with timestamps; Spark's executor list from the History Server REST API afterwards.
set -uo pipefail
R=~/results/T1/dynamic-allocation; mkdir -p $R; K="kubectl --context kind-crypto -n spark"
cd ~/Big-data-Capstone-Project
DATE=${DATE:-2025-09-01}
(kubectl --context kind-crypto -n spark get pods -l spark-role=executor -w --output-watch-events \
   -o custom-columns=NAME:.metadata.name,SELECTOR:.metadata.labels.spark-app-selector,PHASE:.status.phase,NODE:.spec.nodeName,DELETED:.metadata.deletionTimestamp 2>&1 \
   | while read -r l; do echo "$(date -u +%T) $l"; done > $R/executor-pods-watch.txt) & w=$!
(while sleep 5; do $K get pods -l spark-role=executor --no-headers -o custom-columns=S:.metadata.labels.spark-app-selector,P:.status.phase 2>/dev/null | sed "s/^/$(date -u +%T) /"; done > $R/executor-samples.txt) & c=$!
t0=$(date +%s)
WAIT=1 TIMEOUT=7200 JOB=batch-silver ARGS="--kind trades --dates $DATE --no-bucketed" PROFILE=local-ha make batch-run > $R/batch-run.log 2>&1; rc=$?
echo "rc=$rc wall=$(( $(date +%s)-t0 ))s" >> $R/batch-run.log
sleep 10; kill $w $c 2>/dev/null
app=$(grep -o 'batch-silver-run-[0-9]*' $R/batch-run.log | head -1)
id=$($K get sparkapplication $app -o jsonpath='{.status.sparkApplicationId}')
echo "app=$app id=$id" >> $R/batch-run.log
kubectl --context kind-crypto get --raw "/api/v1/namespaces/spark/services/spark-history-server:18080/proxy/api/v1/applications/$id/allexecutors" > $R/allexecutors.json
grep "^.* $id Running" $R/executor-samples.txt | awk '{print $1}' | uniq -c | awk '{print $2, $1}' > $R/executor-count.txt
echo DA_RUN_DONE
