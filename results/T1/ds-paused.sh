#!/usr/bin/env bash
# T1 data scaling, streams paused (same setup as vertical-horizontal; 1d point = vh-4x1c-2g). Usage: ds-paused.sh 7 [30]
set -uo pipefail
export IMAGE=${IMAGE:-cryptopipe-spark:t1-947bdce}
cd ~/Big-data-Capstone-Project
K="kubectl --context kind-crypto -n spark"; R=~/results/T1
restore() {
  echo "$(date -u +%T) restoring streams"
  PROFILE=local-ha bash -c '. deploy/scripts/lib.sh; for f in deploy/spark/stream-*.yaml deploy/spark/speed/stream-*.yaml; do apply_pipeline_job "$f"; done'
  echo "streams restored $(date -u +%FT%TZ)" >> $R/ops.log
}
echo "paused 4 streams for data scaling $* $(date -u +%FT%TZ)" >> $R/ops.log
$K delete sparkapplication stream-bronze stream-ohlcv stream-market stream-alerts --wait=true
trap restore EXIT
sleep 30
for d in "$@"; do
  dates=$(python3 -c "import datetime as t;print(','.join(str(t.date(2025,9,1)+t.timedelta(i)) for i in range($d)))")
  ~/results/T1/fixed-run.sh "ds-${d}d" 4 1 2g 384m $R/data-scaling -- --kind trades --dates "$dates" --no-bucketed --write-partitions $((8*d))
  $K delete sparkapplication "ds-${d}d" --wait=true >/dev/null 2>&1
done
echo DS_DONE
