#!/usr/bin/env bash
# Opt-in autoscaling (owner A, T1): metrics-server (resource metrics API for `kubectl top` and HPAs) and the
# Streamlit HPA. Called by deploy-all.sh when WITH_SCALING=1; safe to rerun. Spark dynamic allocation for the batch
# jobs is applied by lib.sh (dynamic_allocation_job) when the jobs are applied with WITH_SCALING=1.
# Usage: WITH_SCALING=1 make deploy      or      bash deploy/scaling/install.sh
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl helm

log "metrics-server $METRICS_SERVER_CHART_VERSION (kube-system)"
helm repo add metrics-server https://kubernetes-sigs.github.io/metrics-server/ --force-update >/dev/null
helm repo update metrics-server >/dev/null
helm upgrade --install metrics-server metrics-server/metrics-server --kube-context "$KCTX" -n kube-system \
  --version "$METRICS_SERVER_CHART_VERSION" -f "$DEPLOY_DIR/scaling/metrics-server-values.yaml" --wait --timeout 5m \
  >/dev/null
# The aggregated API answers a few seconds after the pod is Ready
for _ in $(seq 1 30); do
  k get --raw /apis/metrics.k8s.io/v1beta1/nodes >/dev/null 2>&1 && break
  sleep 5
done
k top nodes >/dev/null 2>&1 || die "metrics API not available: kubectl -n kube-system logs deploy/metrics-server"
ok "metrics-server ready: kubectl top nodes / kubectl top pods -A"

if k -n serving get deployment market-app >/dev/null 2>&1; then
  k apply -f "$DEPLOY_DIR/scaling/serving-hpa.yaml" >/dev/null
  ok "HPA serving/market-app: CPU 60%, 1-4 replicas (kubectl -n serving get hpa market-app -w)"
else
  warn "serving/market-app not deployed (WITH_SERVING=1): HPA skipped"
fi
