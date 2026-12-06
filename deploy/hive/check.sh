#!/usr/bin/env bash
# Hive Metastore check (owner A, A3):
#   1. schema version in Postgres (schematool -info in the metastore pod)
#   2. Spark app `platform-hive-check write`: database silver, bucketed table, ANALYZE ... FOR ALL COLUMNS
#   3. a NEW Spark app `... verify`: the table, its bucketing and its statistics come back from the metastore
#   RESTART=1 additionally deletes the metastore and Postgres pods between 2 and 3 (persistence test).
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl

APP=platform-hive-check
EXAMPLES="$DEPLOY_DIR/spark/examples"

run_app() {  # mode
  local mode=$1 start state="" driver
  k -n spark delete sparkapplication "$APP" --ignore-not-found --wait=true >/dev/null
  sed "s/arguments: \[write\]/arguments: [$mode]/" "$EXAMPLES/hive-check.yaml" | k apply -f - >/dev/null
  log "submitted $APP ($mode), waiting (timeout 10 min)"
  start=$(date +%s)
  while (( $(date +%s) - start < 600 )); do
    state="$(k -n spark get sparkapplication "$APP" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)"
    case "$state" in COMPLETED|FAILED|SUBMISSION_FAILED|FAILING) break ;; esac
    sleep 5
  done
  driver="$(k -n spark get sparkapplication "$APP" -o jsonpath='{.status.driverInfo.podName}' 2>/dev/null || true)"
  [[ -n "$driver" ]] && k -n spark logs "$driver" --tail=500 2>/dev/null | grep -E 'PLATFORM CHECK|Exception' | grep -v 'at ' | tail -20 || true
  [[ "$state" == COMPLETED ]] || die "$APP ($mode) ended in state '${state:-unknown}' after $(( $(date +%s) - start ))s"
  ok "$APP ($mode) COMPLETED in $(( $(date +%s) - start ))s"
}

# Schema version straight from Postgres: running schematool (a second JVM) inside the metastore container would
# push it over its memory limit.
ver="$(k -n storage exec hive-postgres-0 -- psql -U hive -d metastore -tAc 'select "SCHEMA_VERSION" from "VERSION"' 2>/dev/null)" \
  || die "cannot read the metastore schema version from hive-postgres"
ok "metastore schema version ${ver} (hive-postgres)"
k -n storage rollout status deployment/hive-metastore --timeout=300s >/dev/null

sync_hadoop_conf
k -n spark create configmap "$APP" --from-file="hive-check.py=$EXAMPLES/hive-check.py" \
  --dry-run=client -o yaml | k apply -f - >/dev/null

run_app write
if [[ "${RESTART:-0}" == 1 ]]; then
  log "persistence test: deleting the metastore and Postgres pods"
  k -n storage delete pod -l app.kubernetes.io/name=hive-metastore --wait=true >/dev/null
  k -n storage delete pod hive-postgres-0 --wait=true >/dev/null
  wait_for_rollout storage statefulset/hive-postgres 300s
  wait_for_rollout storage deployment/hive-metastore 600s
fi
run_app verify
k -n spark delete sparkapplication "$APP" --ignore-not-found >/dev/null
ok "Hive Metastore check passed"
