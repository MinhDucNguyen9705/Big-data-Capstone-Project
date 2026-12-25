#!/usr/bin/env bash
# Install (or upgrade) Trino in namespace `query`. Idempotent. Needs HDFS and the Hive Metastore (deploy/hive).
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl

if secure_mode; then
  # The A5 layer needs a Cassandra role, network policies and HDFS read rights for Trino: not written yet.
  warn "Trino skipped: it is not wired for SECURE=1 yet (docs/upgrade-plan.md, known gaps)"
  exit 0
fi

k apply -f "$DEPLOY_DIR/common/namespaces.yaml" >/dev/null
k create namespace query --dry-run=client -o yaml | k apply -f - >/dev/null
sync_hadoop_conf query
checksum="$(sha256sum <"$DEPLOY_DIR/trino/trino.yaml" | cut -c1-16)"
sed "s/@CONFIG_CHECKSUM@/$checksum/" "$DEPLOY_DIR/trino/trino.yaml" | k apply -f - >/dev/null
wait_for_rollout query deployment/trino 600s
ok "Trino ready: trino.query:8080 (catalogs lake, cassandra)"
