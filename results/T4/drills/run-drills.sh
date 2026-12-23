#!/usr/bin/env bash
# T4: the six failure drills, one at a time, on local-ha. batch-silver suspended for the duration (resumed at the end:
# one catch-up run). Between drills: wait until all 4 streams are RUNNING and settled, plus 2 minutes.
set -uo pipefail
cd ~/Big-data-Capstone-Project; export PROFILE=local-ha
R=~/results/T4/drills; K="kubectl --context kind-crypto"
streams_ok() { local n; n=$($K -n spark get sparkapplications --no-headers -o custom-columns=N:.metadata.name,S:.status.applicationState.state | awk '$1 ~ /^stream-/ && $2=="RUNNING"' | wc -l); [[ $n == 4 ]]; }
settle() { local t=0; until streams_ok || (( t > 900 )); do sleep 15; t=$((t+15)); done; echo "$(date -u +%T) streams RUNNING=$(streams_ok && echo yes || echo NO) after ${t}s"; sleep 120; }
$K -n spark patch scheduledsparkapplication batch-silver --type merge -p '{"spec":{"suspend":true}}' >/dev/null
echo "suspended batch-silver for T4 drills $(date -u +%FT%TZ)" >> ~/results/T1/ops.log
trap '$K -n spark patch scheduledsparkapplication batch-silver --type merge -p "{\"spec\":{\"suspend\":false}}" >/dev/null; echo "resumed batch-silver after T4 drills $(date -u +%FT%TZ)" >> ~/results/T1/ops.log' EXIT
for d in hdfs-snapshot-restore stream-driver-kill kafka-broker-down datanode-down cassandra-down namenode-down; do
  settle | tee -a $R/run.log
  echo "$(date -u +%FT%TZ) START $d" | tee -a $R/run.log
  { $K top nodes --no-headers; $K -n spark get sparkapplications --no-headers; } > $R/$d.pre.txt 2>&1
  timeout 2400 bash deploy/drills/$d.sh > $R/$d.log 2>&1; rc=$?
  echo "$(date -u +%FT%TZ) END $d rc=$rc" | tee -a $R/run.log
done
settle | tee -a $R/run.log
echo DRILLS_DONE | tee -a $R/run.log
