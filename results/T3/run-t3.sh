#!/usr/bin/env bash
# T2: run the D4 performance matrix (batch_analytics --stage perf) once on the cluster with the Hive catalog.
# Streams paused for memory headroom (VM froze 2026-12-22 with streams + a big batch). Restored on exit.
set -uo pipefail
cd ~/Big-data-Capstone-Project
K="kubectl --context kind-crypto -n spark"; R=~/results/T3; NAME=t3-gold; IMAGE=${IMAGE:-cryptopipe-spark:t3-269655c}
REF=hdfs://hdfs-namenode.storage:8020/lake/_ref
restore() {
  PROFILE=local-ha bash -c '. deploy/scripts/lib.sh; for f in deploy/spark/stream-*.yaml deploy/spark/speed/stream-*.yaml; do apply_pipeline_job "$f"; done'
  echo "streams restored $(date -u +%FT%TZ)" >> ~/results/T1/ops.log
}
echo "paused 4 streams for T3 gold $(date -u +%FT%TZ)" >> ~/results/T1/ops.log
$K delete sparkapplication stream-bronze stream-ohlcv stream-market stream-alerts --wait=true
trap restore EXIT
sleep 30
$K delete sparkapplication $NAME --ignore-not-found --wait=true
$K get scheduledsparkapplication batch-gold -o json | HIVE=0 EXPERIMENT=t3 python3 ~/results/T2/perf-app.py $NAME $IMAGE 1 2 3g 4g -- \
  ${ARGS:---stage all --write-cassandra --reference-from-kafka --join-recent-days 2} > $R/$NAME.json
$K apply -f $R/$NAME.json; t0=$(date +%s); echo "$(date -u +%FT%TZ) submitted $NAME image=$IMAGE 1 x 2c x 3g+4g"
while :; do s=$($K get sparkapplication $NAME -o jsonpath='{.status.applicationState.state}' 2>/dev/null)
  case "$s" in COMPLETED|FAILED|SUBMISSION_FAILED) break;; esac
  { date -u +%T; $K top pods --no-headers 2>/dev/null | grep -E "^$NAME-driver|-exec-" ; } >> $R/$NAME.top; sleep 15; done
echo "$(date -u +%FT%TZ) $NAME state=$s wall_s=$(( $(date +%s)-t0 ))" | tee -a $R/runs.txt
$K logs $NAME-driver > $R/$NAME-driver-full.log 2>&1

echo T3_DONE
