#!/usr/bin/env bash
# T1 vertical vs horizontal (streams paused) then data scaling (streams running). One job at a time.
set -uo pipefail
cd ~/Big-data-Capstone-Project
K="kubectl --context kind-crypto -n spark"; R=~/results/T1
ARGS1="--kind trades --dates 2025-09-01 --no-bucketed"
restore() {
  echo "$(date -u +%T) restoring streams"
  PROFILE=local-ha bash -c '. deploy/scripts/lib.sh; for f in deploy/spark/stream-*.yaml deploy/spark/speed/stream-*.yaml; do apply_pipeline_job "$f"; done'
  echo "streams restored $(date -u +%FT%TZ)" >> $R/ops.log
}
echo "$(date -u +%T) pausing streams"; echo "paused 4 streams for vertical/horizontal $(date -u +%FT%TZ)" >> $R/ops.log
$K delete sparkapplication stream-bronze stream-ohlcv stream-market stream-alerts --wait=true
trap restore EXIT
sleep 30
for cfg in "vh-1x4c-2g 1 4 2g 384m" "vh-4x1c-2g 4 1 2g 384m" "vh-1x4c-4g 1 4 4g 512m" "vh-4x1c-4g 4 1 4g 512m"; do
  set -- $cfg
  ~/results/T1/fixed-run.sh "$1" "$2" "$3" "$4" "$5" $R/vertical-horizontal -- $ARGS1
  $K delete sparkapplication "$1" --wait=true >/dev/null 2>&1
done
restore; trap - EXIT
sleep 120
for d in 1 7 30; do
  dates=$(python3 -c "import datetime as t;print(','.join(str(t.date(2025,9,1)+t.timedelta(i)) for i in range($d)))")
  ~/results/T1/fixed-run.sh "ds-${d}d" 4 1 2g 384m $R/data-scaling -- --kind trades --dates "$dates" --no-bucketed
  $K delete sparkapplication "ds-${d}d" --wait=true >/dev/null 2>&1
done
echo VH_DATA_DONE
