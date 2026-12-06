#!/usr/bin/env bash
# Install (or upgrade) the Hive Metastore and its Postgres in namespace `storage`. Owner: A (A3). Idempotent.
# Needs: HDFS deployed (ConfigMap hdfs-config, /lake/warehouse) and the cryptopipe-hive image (make build-images).
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl

# DB password: generated once, kept in a Secret, never printed or committed. Rerunning keeps the existing one
# (Postgres only reads POSTGRES_PASSWORD when it initializes an empty data folder).
if ! k -n storage get secret hive-metastore-db >/dev/null 2>&1; then
  pw="$(head -c 24 /dev/urandom | base64 | tr -d '/+=' | head -c 32)"
  k -n storage create secret generic hive-metastore-db --from-literal=password="$pw" >/dev/null
  unset pw
  ok "Secret hive-metastore-db created (storage)"
fi

# With SECURE=1 the metastore acts on HDFS as `batch`, the owner of /lake/warehouse (deploy/security).
k_apply_workloads -k "$DEPLOY_DIR/hive" --hadoop-user batch >/dev/null
wait_for_rollout storage statefulset/hive-postgres 300s
wait_for_rollout storage deployment/hive-metastore 600s
ok "Hive Metastore ready: thrift://hive-metastore.storage:9083 (warehouse hdfs:///lake/warehouse)"
