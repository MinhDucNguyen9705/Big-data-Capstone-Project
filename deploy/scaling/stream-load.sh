#!/usr/bin/env bash
# Run the speed-layer scaling test on Kubernetes (owner A, T1): render deploy/scaling/stream-load.yaml, submit it,
# sample `kubectl top` of its pods every 15 s and save the job's JSON result lines.
# Usage: EXECUTORS=2 PARTITIONS="6 12" SPEEDS="10 50 100" [MINUTES=30 DATE=2025-09-01 MAX_OFFSETS=100000]
#        [PREFILL=1] [OUT=dir] deploy/scaling/stream-load.sh
# PREFILL=1 publishes the whole input before the query starts and times only the drain (Spark's own rate; without
# it the single-threaded replayer in the driver is the limit).
# Needs metrics-server for the CPU samples (WITH_SCALING=1); without it the run still works, CPU is "n/a".
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl

EXECUTORS="${EXECUTORS:-1}" PARTITIONS="${PARTITIONS:-6}" SPEEDS="${SPEEDS:-10 50 100}"
MINUTES="${MINUTES:-30}" DATE="${DATE:-2025-09-01}" MAX_OFFSETS="${MAX_OFFSETS:-100000}"
extra=""; [[ "${PREFILL:-0}" == 1 ]] && extra=', "--prefill"'
name="stream-load-e${EXECUTORS}-$(date -u +%H%M%S)"
OUT="${OUT:-$REPO_ROOT/data/load/$name}"
mkdir -p "$OUT"
flow() { local out="" x; for x in $1; do out+="${out:+, }\"$x\""; done; echo "$out"; }   # "6 12" -> "6", "12"
max_partitions=$(tr ' ' '\n' <<<"$PARTITIONS" | sort -n | tail -1)

sed -e "s/__NAME__/$name/" -e "s/__EXECUTORS__/$EXECUTORS/" -e "s/__PARTITIONS__/$(flow "$PARTITIONS")/" \
    -e "s/__SPEEDS__/$(flow "$SPEEDS")/" -e "s/__MAX_OFFSETS__/$MAX_OFFSETS/" -e "s/__SHUFFLE__/$max_partitions/" \
    -e "s/__EXTRA_ARGS__/$extra/" -e "s/__MINUTES__/$MINUTES/g" -e "s/__DATE__/$DATE/g" "$DEPLOY_DIR/scaling/stream-load.yaml" > "$OUT/app.yaml"
k apply -f "$OUT/app.yaml" >/dev/null
ok "submitted $name (executors=$EXECUTORS partitions=$PARTITIONS speeds=$SPEEDS); output in $OUT"

state=""
while :; do
  state="$(k -n spark get sparkapplication "$name" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)"
  case "$state" in COMPLETED|FAILED|SUBMISSION_FAILED) break ;; esac
  { date -u +%FT%TZ; k -n spark top pods -l cryptopipe.io/load-test=true --no-headers 2>/dev/null || echo "n/a"; } \
    >> "$OUT/top.txt"
  sleep 15
done
k -n spark logs "$name-driver" -c cut-input > "$OUT/input.txt" 2>/dev/null || true
k -n spark logs "$name-driver" > "$OUT/driver.log" 2>/dev/null || true
grep '^{"speed"' "$OUT/driver.log" > "$OUT/results.jsonl" || true
[[ "$state" == COMPLETED ]] || die "$name ended in state '$state' (see $OUT/driver.log)"
ok "$name COMPLETED: $(wc -l < "$OUT/results.jsonl") measurements in $OUT/results.jsonl"
k -n spark delete sparkapplication "$name" --wait=false >/dev/null
