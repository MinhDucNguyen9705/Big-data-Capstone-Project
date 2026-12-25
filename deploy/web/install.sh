#!/usr/bin/env bash
# Install (or upgrade) the web app in namespace `serving`. Idempotent. It starts without the API and says "Offline" then.
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl

if secure_mode; then
  warn "web app skipped: its API is not wired for SECURE=1 yet (docs/upgrade-plan.md, known gaps)"
  exit 0
fi
image_id="$(docker image inspect -f '{{.Id}}' cryptopipe-web:latest 2>/dev/null | cut -c8-19 || true)"
sed "s/@IMAGE_ID@/${image_id:-unknown}/" "$DEPLOY_DIR/web/web.yaml" | k apply -f - >/dev/null
wait_for_rollout serving deployment/crypto-web 180s
ok "web app ready: kubectl -n serving port-forward svc/crypto-web 8088:8080, then http://localhost:8088"
