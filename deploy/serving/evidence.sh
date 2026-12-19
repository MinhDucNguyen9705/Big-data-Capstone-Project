#!/usr/bin/env bash
# Owner: E | E5. Read-only evidence collection; never dumps Secrets or seeds demo data.
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl git curl
OUT="${EVIDENCE_DIR:-$REPO_ROOT/data/evidence/$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"
git rev-parse HEAD > "$OUT/commit.txt"
git status --short > "$OUT/worktree.txt"
k get pods -A -o wide > "$OUT/pods.txt"
k -n spark get sparkapplications,scheduledsparkapplications -o wide > "$OUT/spark-jobs.txt"
k get events -A --sort-by=.lastTimestamp > "$OUT/events.txt"
k -n serving logs deployment/market-app --tail=200 > "$OUT/app.log"
curl --fail --silent --show-error "${APP_URL:-http://127.0.0.1:8501}/_stcore/health" > "$OUT/app-health.txt"
# Run after both Grafana/Cassandra forwards and GRAFANA_PASSWORD are set (existing live gate).
"$(python_bin)" -m cryptopipe.serving.check --require-live > "$OUT/live-gate.txt" 2>&1
echo "Read-only evidence saved: $OUT"
echo "Also capture screenshots of every app tab, Grafana alerts, Loki logs and the recorded demo video."
echo "These checks do not certify pending ML/alerts producer outputs; see docs/deployment.md, E5."
