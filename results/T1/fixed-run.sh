#!/usr/bin/env bash
# fixed-run.sh NAME INSTANCES CORES MEMORY OVERHEAD OUTDIR -- ARGS...: submit, sample top, wait, save logs + timing
set -uo pipefail
name=$1 n=$2 c=$3 m=$4 o=$5 out=$6; shift 6; [[ "${1:-}" == -- ]] && shift
K="kubectl --context kind-crypto -n spark"; mkdir -p "$out"
$K delete sparkapplication "$name" --ignore-not-found --wait=true >/dev/null
$K get scheduledsparkapplication batch-silver -o json | python3 ~/results/T1/fixed-run.py "$name" "$n" "$c" "$m" "$o" -- "$@" > "$out/$name.json"
$K apply -f "$out/$name.json" >/dev/null; t0=$(date +%s); echo "$(date -u +%T) submitted $name ($n x ${c}c x $m+$o) args: $*"
while :; do s=$($K get sparkapplication "$name" -o jsonpath='{.status.applicationState.state}' 2>/dev/null)
  case "$s" in COMPLETED|FAILED|SUBMISSION_FAILED) break;; esac
  { date -u +%T; $K top pods --no-headers 2>/dev/null | grep -E "^$name-driver|batch-silver-.*-exec-" ; } >> "$out/$name.top"; sleep 15; done
wall=$(( $(date +%s)-t0 ))
$K logs "$name-driver" 2>/dev/null | grep -vE '^[0-9]{2}/[0-9]{2}/[0-9]{2} [0-9:]{8} (INFO|WARN|DEBUG)|^\s+at ' > "$out/$name.log"
st=$($K get sparkapplication "$name" -o jsonpath='{.status.lastSubmissionAttemptTime} {.status.terminationTime}')
jt=$(grep -E "^\s+time\s" "$out/$name.log" | tail -1 | awk '{print $2}')
echo "$name state=$s wall_s=$wall job_time_s=${jt:-n/a} executors=$n cores=$c mem=$m+$o times=$st" | tee -a "$out/results.txt"
[[ "$s" == COMPLETED ]]
