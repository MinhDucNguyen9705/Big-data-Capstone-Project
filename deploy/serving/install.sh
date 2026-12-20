#!/usr/bin/env bash
# Owner: E. Build the image on the VM before installing. No cluster deletion or synthetic seeding.
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl
if secure_mode; then
  k apply --dry-run=client -o json -f "$DEPLOY_DIR/serving/app.yaml" \
    | "$(python_bin)" "$DEPLOY_DIR/security/secure_workload.py" --cassandra-role reader \
    | k apply -f -
  k apply -f "$DEPLOY_DIR/serving/networkpolicies.yaml"
else
  k apply -f "$DEPLOY_DIR/serving/app.yaml"
  k delete -f "$DEPLOY_DIR/serving/networkpolicies.yaml" --ignore-not-found
fi
wait_for_rollout serving deployment/market-app 300s
ok "Market app ready: kubectl -n serving port-forward svc/market-app 8501:8501"
