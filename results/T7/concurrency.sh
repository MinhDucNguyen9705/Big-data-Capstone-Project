#!/usr/bin/env bash
# T7: 1-day batch_silver WHILE the 4 streams run (T1 ds-1d-streams-up: 634 s on one VM). 4 executors requested.
set -uo pipefail
R=~/results/T7/concurrency; mkdir -p $R; K="kubectl --context k3s-crypto -n spark"
sleep 120   # streams settle after the restore
for p in large any; do
  name="k3s-1d-4x-$p-streams"
  ~/results/T7/run-k3s.sh "$name" 4 2g 384m $R $p -- --kind trades --dates 2025-09-01 --no-bucketed --write-partitions 8
  $K delete sparkapplication "$name" --wait=true >/dev/null 2>&1; sleep 30
done
echo CONC_DONE
