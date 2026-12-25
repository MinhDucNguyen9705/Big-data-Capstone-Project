#!/usr/bin/env bash
# T7 scaling on the 3-host K3s cluster, streams paused (same shape and arguments as T1 ds-paused.sh).
#   1 host : 4 executors on crypto-vm (T1 shape, 4 x 1c x 2g+384m)
#   3 hosts: 6 executors (4 on crypto-vm + 1 per e2-standard-2 agent), each 1 real core
set -uo pipefail
cd ~/wt-T7; export PATH=$PWD/.venv/bin:$PATH
K="kubectl --context k3s-crypto -n spark"; R=~/results/T7/scaling; mkdir -p $R
restore() {
  echo "$(date -u +%T) restoring streams"
  PROFILE=k3s bash -c '. deploy/scripts/lib.sh; for f in deploy/spark/stream-*.yaml deploy/spark/speed/stream-*.yaml; do apply_pipeline_job "$f"; done' >/dev/null
  echo "streams restored $(date -u +%FT%TZ)" >> $R/ops.log
}
echo "paused 4 streams $(date -u +%FT%TZ)" >> $R/ops.log
$K delete sparkapplication stream-bronze stream-ohlcv stream-market stream-alerts --wait=true
trap restore EXIT
sleep 30
dates() { python3 -c "import datetime as t;print(','.join(str(t.date(2025,9,1)+t.timedelta(i)) for i in range($1)))"; }
for spec in "1 4 large" "1 6 any" "7 4 large" "7 6 any"; do
  set -- $spec; d=$1 n=$2 p=$3; name="k3s-${d}d-${n}x-${p}"
  ~/results/T7/run-k3s.sh "$name" "$n" 2g 384m $R $p -- --kind trades --dates "$(dates $d)" --no-bucketed --write-partitions $((8*d))
  $K delete sparkapplication "$name" --wait=true >/dev/null 2>&1
  sleep 20
done
echo SCALING_DONE
