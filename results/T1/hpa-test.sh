#!/usr/bin/env bash
# T1 HPA test: load the Streamlit Service, record HPA/replicas/CPU every 15 s until scaled back to 1.
set -uo pipefail
R=~/results/T1/hpa; mkdir -p $R; K="kubectl --context kind-crypto -n serving"
cd ~/Big-data-Capstone-Project
$K delete job serving-loadgen --ignore-not-found --wait=true >/dev/null
sed -e 's/value: "300" }/value: "360" }/' deploy/scaling/serving-loadgen.yaml | $K apply -f - >/dev/null
echo "load start $(date -u +%FT%TZ)" | tee $R/timeline.txt
(kubectl --context kind-crypto -n serving get hpa market-app -w --output-watch-events 2>&1 | while read -r l; do echo "$(date -u +%T) $l"; done > $R/hpa-watch.txt) & w=$!
(kubectl --context kind-crypto -n serving get events -w --field-selector involvedObject.kind=HorizontalPodAutoscaler 2>&1 | while read -r l; do echo "$(date -u +%T) $l"; done > $R/hpa-events.txt) & e=$!
start=$(date +%s); back=0
while :; do
  t=$(( $(date +%s) - start ))
  reps=$($K get deploy market-app -o jsonpath='{.status.replicas}/{.status.readyReplicas}')
  cpu=$($K get hpa market-app -o jsonpath='{.status.currentMetrics[0].resource.current.averageUtilization}')
  echo "$(date -u +%T) t=${t}s replicas(total/ready)=$reps hpa_cpu=${cpu}%" >> $R/timeline.txt
  { echo "== $(date -u +%T) t=${t}s"; $K top pods --no-headers 2>/dev/null; } >> $R/top-pods.txt
  job=$($K get job serving-loadgen -o jsonpath='{.status.succeeded}' 2>/dev/null)
  if [[ "$job" == 1 && "${reps%%/*}" == 1 && $t -gt 420 ]]; then back=$((back+1)); fi
  (( back >= 2 || t > 1500 )) && break
  sleep 15
done
$K logs job/serving-loadgen > $R/loadgen.jsonl 2>&1
kill $w $e 2>/dev/null; echo "end $(date -u +%FT%TZ)" >> $R/timeline.txt; echo HPA_TEST_DONE
