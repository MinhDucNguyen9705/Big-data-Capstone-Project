#!/usr/bin/env bash
# Spark writes an Iceberg table through the Hive catalog on HDFS; Trino must read back exactly the same rows.
# Then prints what Trino sees in the real lake. Uses only lake.platform_check.roundtrip as scratch space.
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"

APP=platform-iceberg-check
trino() { k -n query exec deploy/trino -- trino --output-format TSV --execute "$1" 2>/dev/null; }

sync_hadoop_conf
sync_spark_defaults
k -n spark create configmap "$APP" --from-file="iceberg-check.py=$DEPLOY_DIR/trino/iceberg-check.py" \
  --dry-run=client -o yaml | k apply -f - >/dev/null
k -n spark delete sparkapplication "$APP" --ignore-not-found --wait=true >/dev/null
k apply -f "$DEPLOY_DIR/trino/iceberg-check.yaml" >/dev/null
log "submitted SparkApplication $APP, waiting for it to finish (timeout 8 min)"
state=""
for _ in $(seq 1 96); do
  state="$(k -n spark get sparkapplication "$APP" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)"
  case "$state" in COMPLETED | FAILED | SUBMISSION_FAILED) break ;; esac
  sleep 5
done
[[ "$state" == COMPLETED ]] || { k -n spark logs "$APP-driver" | grep -E 'Error|Exception|Caused' | head -20 || true; die "$APP ended in state '${state:-unknown}'"; }
spark_view="$(k -n spark logs "$APP-driver" | sed -n 's/^ICEBERG CHECK //p')"

trino_view="$(trino "SELECT format('rows=%d sum=%.0f days=%d', count(*), sum(price), count(DISTINCT date)) FROM lake.platform_check.roundtrip")"
[[ -n "$spark_view" && "$spark_view" == "$trino_view" ]] || die "Spark sees '$spark_view', Trino sees '$trino_view'"
ok "Spark and Trino agree on lake.platform_check.roundtrip: $trino_view"

log "tables in the lake (Trino)"
trino "SELECT table_schema || '.' || table_name FROM lake.information_schema.tables WHERE table_schema NOT IN ('information_schema', 'platform_check', 'system') ORDER BY 1"
