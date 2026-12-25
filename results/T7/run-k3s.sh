#!/usr/bin/env bash
# run-k3s.sh NAME INSTANCES MEM OVERHEAD OUTDIR PLACEMENT -- ARGS...   (T7; the T1 fixed-run.sh for the k3s cluster)
#   PLACEMENT: large = executors only on crypto-vm (1 host) | any = all 3 hosts. Driver always on crypto-vm.
#   Executors: 1 core, coreRequest 1 (one real core each: placement follows real capacity), dynamic allocation off.
set -uo pipefail
name=$1 n=$2 m=$3 o=$4 out=$5 place=$6; shift 6; [[ "${1:-}" == -- ]] && shift
K="kubectl --context k3s-crypto -n spark"; mkdir -p "$out"
$K delete sparkapplication "$name" --ignore-not-found --wait=true >/dev/null
$K get scheduledsparkapplication batch-silver -o json \
  | python3 ~/results/T1/fixed-run.py "$name" "$n" 1 "$m" "$o" -- "$@" \
  | PLACE=$place python3 -c '
import json, os, sys
a = json.load(sys.stdin); s = a["spec"]
a["metadata"]["labels"]["cryptopipe.io/experiment"] = "t7"
s["driver"]["coreRequest"] = "500m"; s["executor"]["coreRequest"] = "1"
s["driver"]["nodeSelector"] = {"cryptopipe/host-size": "large"}
if os.environ["PLACE"] == "large": s["executor"]["nodeSelector"] = {"cryptopipe/host-size": "large"}
else: s["executor"]["tolerations"] = [{"key": "cryptopipe/small-host", "operator": "Exists", "effect": "PreferNoSchedule"}]
print(json.dumps(a))' > "$out/$name.json"
$K apply -f "$out/$name.json" >/dev/null; t0=$(date +%s); echo "$(date -u +%T) submitted $name ($n x 1c x $m+$o, $place) args: $*"
while :; do s=$($K get sparkapplication "$name" -o jsonpath='{.status.applicationState.state}' 2>/dev/null)
  case "$s" in COMPLETED|FAILED|SUBMISSION_FAILED) break;; esac
  { date -u +%T; $K get pods -l spark-app-name="$name" -o custom-columns=P:.metadata.name,S:.status.phase,N:.spec.nodeName --no-headers 2>/dev/null
    $K top pods --no-headers 2>/dev/null | grep -E "^$name-driver|-exec-" ; kubectl --context k3s-crypto top nodes --no-headers; } >> "$out/$name.top"
  sleep 15; done
wall=$(( $(date +%s)-t0 ))
$K logs "$name-driver" 2>/dev/null | grep -vE '^[0-9]{2}/[0-9]{2}/[0-9]{2} [0-9:]{8} (INFO|WARN|DEBUG)|^\s+at ' > "$out/$name.log"
jt=$(grep -E "^\s+time\s" "$out/$name.log" | tail -1 | awk '{print $2}')
hosts=$(grep -- "-exec-" "$out/$name.top" | awk '$2=="Running"{print $3}' | sort | uniq -c | awk '{printf "%s:%s ", $2, $1}' )
maxexec=$(awk '/^[0-9][0-9]:/{if(c>m)m=c;c=0;next} /-exec-/ && $2=="Running"{c++} END{if(c>m)m=c;print m+0}' "$out/$name.top")
echo "$name state=$s wall_s=$wall job_time_s=${jt:-n/a} executors=$n place=$place max_running_exec=$maxexec exec_samples_by_host=[$hosts]" | tee -a "$out/results.txt"
[[ "$s" == COMPLETED ]]
