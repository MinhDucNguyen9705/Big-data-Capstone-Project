#!/usr/bin/env bash
# Install (or upgrade) Airflow in namespace `airflow` and make it the only scheduler of the batch jobs. Idempotent.
# Needs: the spark-operator, Trino (the quality checks query it) and the image cryptopipe-airflow (make build-images).
# Usage: deploy/airflow/install.sh            install, then suspend the ScheduledSparkApplications Airflow replaces
#        deploy/airflow/install.sh --off      hand the schedules back to the spark-operator and pause the DAGs
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl helm
SCHEDULED="batch-silver batch-gold batch-stats batch-ml batch-graph"
DAGS="silver_hourly gold_nightly iceberg_maintenance"
af() { k -n airflow exec statefulset/airflow-scheduler -c scheduler -- airflow "$@"; }

suspend_schedules() {  # true | false. `kubectl apply` of the manifests leaves this field alone
  local app
  for app in $SCHEDULED; do
    k -n spark get scheduledsparkapplication "$app" >/dev/null 2>&1 || { warn "$app is not deployed (WITH_JOBS=1)"; continue; }
    k -n spark patch scheduledsparkapplication "$app" --type=merge -p "{\"spec\":{\"suspend\":$1}}" >/dev/null
  done
}

if [[ "${1:-}" == --off ]]; then
  for dag in $DAGS; do af dags pause "$dag" >/dev/null 2>&1 || warn "could not pause $dag"; done
  suspend_schedules false
  ok "the spark-operator runs the batch schedules again; the Airflow DAGs are paused"
  exit 0
fi

if secure_mode; then
  warn "Airflow skipped: it is not wired for SECURE=1 yet (docs/upgrade-plan.md, known gaps)"
  exit 0
fi
k -n query get deployment trino >/dev/null 2>&1 || die "Airflow needs Trino for its quality checks: run deploy/trino/install.sh"

k apply -f "$DEPLOY_DIR/common/namespaces.yaml" >/dev/null
k create namespace airflow --dry-run=client -o yaml | k apply -f - >/dev/null
if ! k -n airflow get secret airflow-secrets >/dev/null 2>&1; then
  rand() { head -c 48 /dev/urandom | base64 | tr -d '/+=\n' | head -c 40; }
  db="$(rand)"
  k -n airflow create secret generic airflow-secrets \
    --from-literal=db-password="$db" \
    --from-literal=connection="postgresql://airflow:$db@airflow-postgres.airflow:5432/airflow" \
    --from-literal=fernet-key="$(head -c 32 /dev/urandom | base64 | tr '/+' '_-')" \
    --from-literal=jwt-secret="$(rand)" \
    --from-literal=api-secret-key="$(rand)" \
    --from-literal=admin-password="$(rand | head -c 20)" >/dev/null
  unset db
  ok "Secret airflow-secrets created (airflow)"
fi
k apply -f "$DEPLOY_DIR/airflow/postgres.yaml" -f "$DEPLOY_DIR/airflow/rbac.yaml" >/dev/null
wait_for_rollout airflow statefulset/airflow-postgres 300s

# The image id in the values: a rebuilt `latest` with new DAGs restarts the pods.
image_id="$(docker image inspect -f '{{.Id}}' cryptopipe-airflow:latest 2>/dev/null | cut -c8-19 || true)"
# A Job's pod template is immutable: the migration Job of the previous install would block the upgrade.
k -n airflow delete job airflow-run-airflow-migrations --ignore-not-found --wait=true >/dev/null
log "installing Airflow (chart $AIRFLOW_CHART_VERSION)"
h upgrade --install airflow airflow --repo https://airflow.apache.org --version "$AIRFLOW_CHART_VERSION" -n airflow \
  -f "$DEPLOY_DIR/airflow/values.yaml" --set images.airflow.tag=latest \
  --set-string "airflowPodAnnotations.cryptopipe\.io/image=${image_id:-unknown}" --wait --timeout 15m >/dev/null

# The password goes through stdin, never through a command line.
k -n airflow get secret airflow-secrets -o go-template='{{index .data "admin-password" | base64decode}}' \
  | k -n airflow exec -i statefulset/airflow-scheduler -c scheduler -- bash -c '
      read -r pw || true
      airflow users list -o plain 2>/dev/null | grep -qw admin \
        || airflow users create -r Admin -u admin -e admin@example.com -f admin -l user -p "$pw" >/dev/null 2>&1'
af pools set spark_heavy "${SPARK_HEAVY_SLOTS:-1}" "Heavy Spark jobs running at the same time" >/dev/null

suspend_schedules true
for dag in $DAGS; do af dags unpause "$dag" >/dev/null 2>&1 || true; done
ok "Airflow ready: kubectl -n airflow port-forward svc/airflow-api-server 8080 (user admin, password: Secret airflow-secrets, key admin-password)"
