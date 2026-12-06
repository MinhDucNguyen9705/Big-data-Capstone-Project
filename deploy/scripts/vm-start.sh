#!/usr/bin/env bash
# Bring the stack back after the VM was stopped (owner A, A1). Run ON THE VM after
# `gcloud compute instances start crypto-vm` (deploy/vm/README.md). The kind node containers restart with Docker
# and every component recovers by itself (Kafka, HDFS and Cassandra keep their volumes, the streams resume from their
# HDFS checkpoints); this script waits for that, removes what the shutdown left behind, and runs the smoke test.
#   1. nodes Ready, DNS, Kafka, HDFS, Cassandra
#   2. remove pods left over from before the shutdown (Unknown) or failed during boot (pollers, old executors), and
#      orphaned Spark executors (owned by the SparkApplication, not the driver, so a dead driver does not take its
#      executors with it)
#   3. both streams RUNNING, otherwise re-applied with the same identity as `make deploy` (apply_pipeline_job)
#   4. make smoke (SKIP_SPARK=1 by default: the sample Spark job adds ~3 min; SKIP_SPARK=0 to run it)
# Usage: make vm-start   or   bash deploy/scripts/vm-start.sh
set -uo pipefail
. "$(dirname "$0")/lib.sh"
require_tools kind kubectl docker jq
start=$(date +%s)

# 1. Cluster and stateful components
docker start "$CLUSTER_NAME-control-plane" $(kind get nodes --name "$CLUSTER_NAME" 2>/dev/null | grep -v control-plane) \
  >/dev/null 2>&1 || true   # normally already running (restart policy); harmless if so
log "waiting for nodes, DNS, Kafka, HDFS, Cassandra"
k wait --for=condition=Ready nodes --all --timeout=300s >/dev/null || die "nodes not Ready after 5 min (see deploy/vm/README.md, Troubleshooting)"
wait_for_rollout kube-system deployment/coredns 300s
k -n kafka wait kafka/crypto --for=condition=Ready --timeout=600s >/dev/null || warn "Kafka CR not Ready after 10 min"
wait_for_rollout storage statefulset/hdfs-namenode 600s
wait_for_rollout storage statefulset/hdfs-datanode 600s
k -n storage get statefulset cassandra >/dev/null 2>&1 && wait_for_rollout storage statefulset/cassandra 600s
ok "nodes, DNS, Kafka, HDFS and Cassandra up ($(($(date +%s) - start)) s)"

# 2. Leftovers
unknown="$(k get pods -A --no-headers 2>/dev/null | awk '$4 == "Unknown" {print $1 "/" $2}')"
for p in $unknown; do k -n "${p%%/*}" delete pod "${p#*/}" --force --grace-period=0 >/dev/null 2>&1; done
failed="$(k get pods -A --field-selector=status.phase=Failed --no-headers 2>/dev/null | wc -l | tr -d ' ')"
k delete pods -A --field-selector=status.phase=Failed --wait=false >/dev/null 2>&1 || true
ok "removed $(wc -w <<<"$unknown" | tr -d ' ') Unknown and $failed Failed pods"

# 3. Streams. Wait while the operator is still resubmitting, re-apply only a FAILED or missing application.
for f in "$DEPLOY_DIR"/spark/stream-*.yaml; do
  grep -q '^kind: SparkApplication' "$f" || continue   # stream-config / stream-rbac are not applications
  app="$(awk '/^metadata:/ {m=1} m && /^  name:/ {print $2; exit}' "$f")"; s=""
  for _ in $(seq 1 30); do
    s="$(k -n spark get sparkapplication "$app" -o jsonpath='{.status.applicationState.state}' 2>/dev/null)"
    [[ "$s" == RUNNING || "$s" == FAILED || -z "$s" ]] && break
    sleep 10
  done
  if [[ "$s" == RUNNING ]]; then
    ok "$app RUNNING"
  else
    warn "$app is '${s:-missing}': re-applying"
    k -n spark delete -f "$f" --ignore-not-found --wait=true >/dev/null
    apply_pipeline_job "$f" >/dev/null
  fi
done
# Orphaned executors: Running executor pods whose application run (spark-app-selector) is not the current one.
orphans=0
for app in $(k -n spark get sparkapplications -o jsonpath='{.items[*].metadata.name}'); do
  current="$(k -n spark get sparkapplication "$app" -o jsonpath='{.status.sparkApplicationId}')"
  [[ -n "$current" ]] || continue
  for p in $(k -n spark get pods -l "spark-role=executor,sparkoperator.k8s.io/app-name=$app" \
      --field-selector=status.phase=Running -o json | jq -r --arg c "$current" \
      '.items[] | select(.metadata.labels["spark-app-selector"] != $c) | .metadata.name'); do
    k -n spark delete pod "$p" --wait=false >/dev/null && orphans=$((orphans + 1))
  done
done
ok "removed $orphans orphaned executor(s)"

log "pods not Running/Completed:"
k get pods -A --no-headers | grep -vE 'Running|Completed' || echo "  none"
ok "cluster back in $(($(date +%s) - start)) s; running make smoke"
SKIP_SPARK="${SKIP_SPARK:-1}" bash "$DEPLOY_DIR/scripts/smoke-test.sh"
