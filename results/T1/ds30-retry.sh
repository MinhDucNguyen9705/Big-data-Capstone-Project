#!/usr/bin/env bash
# ds-30d retry: streams already paused and batch-silver already suspended by attempt 1. Shuffle partitions scale
# with the data like --write-partitions (8 per day = 240); attempt 1 at the manifest's 8 OOMKilled 3 executors.
set -uo pipefail
export IMAGE=cryptopipe-spark:t1-947bdce SHUFFLE=240
cd ~/Big-data-Capstone-Project
K="kubectl --context kind-crypto -n spark"; R=~/results/T1
done_() {
  echo "$(date -u +%T) restoring streams"
  PROFILE=local-ha bash -c '. deploy/scripts/lib.sh; for f in deploy/spark/stream-*.yaml deploy/spark/speed/stream-*.yaml; do apply_pipeline_job "$f"; done'
  echo "streams restored $(date -u +%FT%TZ)" >> $R/ops.log
  $K patch scheduledsparkapplication batch-silver --type merge -p '{"spec":{"suspend":false}}' >/dev/null
  echo "resumed batch-silver after ds-30d $(date -u +%FT%TZ)" >> $R/ops.log
}
trap done_ EXIT
echo "ds-30d attempt 2 (shuffle 240) $(date -u +%FT%TZ)" >> $R/ops.log
dates=$(python3 -c "import datetime as t;print(','.join(str(t.date(2025,9,1)+t.timedelta(i)) for i in range(30)))")
$R/fixed-run.sh ds-30d 4 1 2g 384m $R/data-scaling -- --kind trades --dates "$dates" --no-bucketed --write-partitions 240
$K delete sparkapplication ds-30d --wait=true >/dev/null 2>&1
echo DS_DONE
