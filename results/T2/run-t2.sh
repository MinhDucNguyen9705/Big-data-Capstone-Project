#!/usr/bin/env bash
# T2: run the D4 performance matrix (batch_analytics --stage perf) once on the cluster with the Hive catalog.
# Streams paused for memory headroom (VM froze 2026-12-22 with streams + a big batch). Restored on exit.
set -uo pipefail
cd ~/Big-data-Capstone-Project
K="kubectl --context kind-crypto -n spark"; R=~/results/T2; NAME=t2-perf; IMAGE=${IMAGE:-cryptopipe-spark:t2-f244154}
REF=hdfs://hdfs-namenode.storage:8020/lake/_ref
restore() {
  PROFILE=local-ha bash -c '. deploy/scripts/lib.sh; for f in deploy/spark/stream-*.yaml deploy/spark/speed/stream-*.yaml; do apply_pipeline_job "$f"; done'
  echo "streams restored $(date -u +%FT%TZ)" >> ~/results/T1/ops.log
}
echo "paused 4 streams for T2 perf $(date -u +%FT%TZ)" >> ~/results/T1/ops.log
$K delete sparkapplication stream-bronze stream-ohlcv stream-market stream-alerts --wait=true
trap restore EXIT
sleep 30
$K delete sparkapplication $NAME --ignore-not-found --wait=true
$K get scheduledsparkapplication batch-gold -o json | python3 $R/perf-app.py $NAME $IMAGE 2 2 3g 1g -- \
  --stage perf --dates 2025-09-01,2025-09-02 --metadata $REF/asset_meta.jsonl --fear-greed $REF/fear_greed.jsonl > $R/$NAME.json
$K apply -f $R/$NAME.json; t0=$(date +%s); echo "$(date -u +%FT%TZ) submitted $NAME image=$IMAGE 2 x 2c x 3g+1g"
while :; do s=$($K get sparkapplication $NAME -o jsonpath='{.status.applicationState.state}' 2>/dev/null)
  case "$s" in COMPLETED|FAILED|SUBMISSION_FAILED) break;; esac
  { date -u +%T; $K top pods --no-headers 2>/dev/null | grep -E "^$NAME-driver|-exec-" ; } >> $R/$NAME.top; sleep 15; done
echo "$(date -u +%FT%TZ) $NAME state=$s wall_s=$(( $(date +%s)-t0 ))" | tee -a $R/runs.txt
$K logs $NAME-driver > $R/$NAME-driver-full.log 2>&1
grep '^perf_result\|"experiment"' $R/$NAME-driver-full.log > $R/perf_results.jsonl || true
NN="kubectl --context kind-crypto -n storage exec hdfs-namenode-0 -c namenode --"
rm -rf $R/performance; mkdir -p $R/performance
for d in results plans; do
  for f in $($NN hdfs dfs -ls -C /lake/_profile/performance/$d 2>/dev/null | grep -v _SUCCESS); do
    $NN hdfs dfs -cat "$f" >> $R/performance/$d.$( [[ $d == results ]] && echo csv || echo jsonl ) ; done; done
echo T2_DONE
