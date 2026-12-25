#!/usr/bin/env bash
# Install (or upgrade) Redis, the web API and the live price publisher in namespace `serving`. Idempotent.
# Needs Cassandra, Kafka and Trino at run time, but starts without them: a missing source is reported per request.
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl

if secure_mode; then
  warn "web API skipped: it is not wired for SECURE=1 yet (docs/upgrade-plan.md, known gaps)"
  exit 0
fi
k apply -f "$DEPLOY_DIR/api/redis.yaml" >/dev/null
wait_for_rollout serving deployment/redis 180s
image_id="$(docker image inspect -f '{{.Id}}' cryptopipe-api:latest 2>/dev/null | cut -c8-19 || true)"
sed "s/@IMAGE_ID@/${image_id:-unknown}/" "$DEPLOY_DIR/api/api.yaml" | k apply -f - >/dev/null
wait_for_rollout serving deployment/crypto-api 300s
wait_for_rollout serving deployment/price-publisher 300s
ok "web API ready: crypto-api.serving:8000, docs at /api/docs (kubectl -n serving port-forward svc/crypto-api 8000)"
