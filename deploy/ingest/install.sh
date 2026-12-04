#!/usr/bin/env bash
# Owner: B, A3. Called by deploy/scripts/deploy-all.sh (`make deploy`) when present; safe to rerun.
# Needs: namespace `ingest` + ConfigMap cryptopipe-env (cluster-up), Kafka + topics (deploy-all step 2) and the
# cryptopipe-ingest image in kind (`make build-images`).
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl

k get namespace ingest >/dev/null 2>&1 || k create namespace ingest
k -n ingest get configmap cryptopipe-env >/dev/null 2>&1 \
  || k apply -n ingest -f "$DEPLOY_DIR/common/cryptopipe-env.yaml"

# k_apply_workloads (lib.sh) = kubectl apply; with SECURE=1 (A5) it adds each workload's Kafka credentials.
k_apply_workloads -k "$DEPLOY_DIR/ingest" \
  --map binance-producer=binance-producer,coinbase-producer=coinbase-producer,coingecko-poller=pollers,fear-greed-poller=pollers
wait_for_rollout ingest deployment/binance-producer 300s
wait_for_rollout ingest deployment/coinbase-producer 300s

# One poll now, so ref.asset_meta and ref.fear_greed are not empty until the first schedule fires.
stamp="$(date -u +%Y%m%d%H%M%S)"
for cj in coingecko-poller fear-greed-poller; do
  k -n ingest create job "$cj-init-$stamp" --from="cronjob/$cj" >/dev/null
  if k -n ingest wait "job/$cj-init-$stamp" --for=condition=complete --timeout=180s >/dev/null; then
    ok "$cj: first poll done"
  else
    warn "$cj: first poll did not complete; see: kubectl -n ingest logs job/$cj-init-$stamp"
  fi
done

bash "$DEPLOY_DIR/ingest/check.sh"
