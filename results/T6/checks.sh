#!/usr/bin/env bash
# T6 checks on crypto-t6 after bringup.sh: state, smoke, security, serving evidence. Outputs in ~/results/T6/.
set -uo pipefail
export CLUSTER_NAME=crypto-t6 PROFILE=local-ha
export PATH=~/Big-data-Capstone-Project/.venv/bin:$PATH PYTHONPATH=~/wt-int/src
R=~/results/T6; K="kubectl --context kind-crypto-t6"
cd ~/wt-int
step() { echo "=== $(date -u +%FT%TZ) $*"; }
step state
{ date -u; $K get nodes -o wide; $K get pods -A -o wide; } > $R/pods.txt
$K get sparkapplications,scheduledsparkapplications -A > $R/spark-jobs.txt
$K get hpa -A > $R/hpa.txt 2>&1; $K top nodes > $R/top-nodes.txt 2>&1
$K get kafka,kafkanodepool,kafkatopic,kafkauser -A > $R/kafka.txt 2>&1
$K get networkpolicy -A > $R/netpol.txt
step smoke;    make smoke > $R/smoke.log 2>&1; echo "smoke rc=$?"
step security; bash deploy/security/check.sh > $R/security.log 2>&1; echo "security rc=$?"
step serving
$K -n serving port-forward svc/market-app 8501:8501 >/dev/null 2>&1 & pf=$!; sleep 5
export GRAFANA_PASSWORD="$($K -n monitoring get secret cryptopipe-grafana-admin -o jsonpath='{.data.admin-password}' | base64 --decode)"
EVIDENCE_DIR=$R/evidence bash deploy/serving/evidence.sh > $R/evidence.log 2>&1; echo "evidence rc=$?"
python -m cryptopipe.serving.check > $R/grafana-check.txt 2>&1; echo "grafana check rc=$?"
unset GRAFANA_PASSWORD; kill $pf
step CHECKS_DONE
