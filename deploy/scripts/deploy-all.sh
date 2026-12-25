#!/usr/bin/env bash
# Deploy everything onto the cluster created by cluster-up.sh, in dependency order, waiting at each step.
# Owner: A (Platform). Idempotent; never deletes data (only the finished hdfs-init-lake Job, to rerun it).
# Usage: PROFILE=local|local-ha|lite|cloud|k3s WITH_JOBS=0|1 SECURE=0|1 deploy/scripts/deploy-all.sh
#   WITH_JOBS=1 also applies C's deploy/spark/stream-*.yaml and speed/stream-*.yaml (with their metrics Service), and
#   the batch-*.yaml schedules. WITH_SERVING=1 / WITH_LOGGING=1 (read by deploy/monitoring/install.sh) add E's
#   Streamlit app and Loki + Alloy. WITH_SCALING=1 (T1, deploy/scaling) adds metrics-server, the Streamlit HPA and
#   Spark dynamic allocation for batch-silver/batch-gold (DA_MIN_EXECUTORS/DA_MAX_EXECUTORS, default 1/4).
#   WITH_AVRO=1 (T5) deploys the Schema Registry and switches the producers and the
#   raw.* streams to Avro (deploy/schema-registry/enable-avro.sh; back with disable-avro.sh). Default: JSON.
#   SECURE=1 adds the A5 security layer (deploy/security/README.md): Kafka TLS + SCRAM + ACLs, per-component
#   credentials, HDFS permissions per user, Cassandra auth, NetworkPolicies. Unset = keep what the cluster runs.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

require_tools kubectl helm
# T7: the K3s profile has no -secure overlays yet (Kafka TLS/SCRAM on k3s is untested); SECURE=1 stays kind/cloud only.
if k3s_profile && [[ "${SECURE:-}" == 1 ]]; then die "SECURE=1 is not supported with PROFILE=k3s (T7)"; fi
WITH_JOBS="${WITH_JOBS:-0}"
PY="$(python_bin)"
start_all=$(date +%s)

# 1. Shared config (also done by cluster-up; repeated so `make deploy` alone picks up changes)
k apply -f "$DEPLOY_DIR/common/namespaces.yaml" >/dev/null
for ns in ingest spark serving; do k -n "$ns" apply -f "$DEPLOY_DIR/common/cryptopipe-env.yaml" >/dev/null; done
ok "namespaces and cryptopipe-env applied"

# 2. Kafka + topics generated from contracts.py
KAFKA_OVERLAY="$PROFILE"
if secure_mode; then KAFKA_OVERLAY="$PROFILE-secure"; fi
log "Kafka (overlay $KAFKA_OVERLAY)"
k apply -k "$DEPLOY_DIR/kafka/overlays/$KAFKA_OVERLAY" >/dev/null
"$PY" "$DEPLOY_DIR/kafka/gen_topics.py" --check >/dev/null \
  || die "deploy/kafka/topics.generated.yaml is out of date: run python deploy/kafka/gen_topics.py"
if [[ "$PROFILE" == cloud || "$PROFILE" == local-ha || "$PROFILE" == k3s ]]; then
  "$PY" "$DEPLOY_DIR/kafka/gen_topics.py" --profile "$PROFILE" -o - | k apply -f - >/dev/null
else
  k apply -f "$DEPLOY_DIR/kafka/topics.generated.yaml" >/dev/null
fi
k -n kafka wait kafka/crypto --for=condition=Ready --timeout=900s >/dev/null
k -n kafka wait kafkatopic --all --for=condition=Ready --timeout=300s >/dev/null
ok "Kafka crypto Ready, $(k -n kafka get kafkatopic --no-headers | wc -l | tr -d ' ') topics Ready"
if secure_mode; then
  k -n kafka wait kafkauser --all --for=condition=Ready --timeout=300s >/dev/null
  bash "$DEPLOY_DIR/scripts/sync-kafka-secrets.sh"
fi

# 3. HDFS + lake folders
log "HDFS (overlay $PROFILE)"
"$PY" "$DEPLOY_DIR/hdfs/gen_lake_dirs.py" --check >/dev/null \
  || die "deploy/hdfs/base/lake-dirs.generated.txt is out of date: run python deploy/hdfs/gen_lake_dirs.py"
k -n storage delete job hdfs-init-lake --ignore-not-found --wait=true >/dev/null
k apply -k "$DEPLOY_DIR/hdfs/overlays/$PROFILE" >/dev/null
wait_for_rollout storage statefulset/hdfs-namenode 600s
wait_for_rollout storage statefulset/hdfs-datanode 600s
k -n storage wait job/hdfs-init-lake --for=condition=Complete --timeout=600s >/dev/null
ok "HDFS ready, lake folders created"
if secure_mode; then
  # The NameNode reads the users' groups (core-site static mapping) at start: restart it once if it predates that.
  if ! k -n storage exec hdfs-namenode-0 -c namenode -- hdfs groups stream 2>/dev/null | grep -qw lake; then
    log "restarting the NameNode to load the HDFS group mapping (core-site.xml)"
    k -n storage rollout restart statefulset/hdfs-namenode >/dev/null
    wait_for_rollout storage statefulset/hdfs-namenode 600s
    k -n storage exec hdfs-namenode-0 -c namenode -- hdfs dfsadmin -safemode wait >/dev/null
  fi
  k -n storage delete job hdfs-permissions --ignore-not-found --wait=true >/dev/null
  k apply -f "$DEPLOY_DIR/security/hdfs-permissions-job.yaml" >/dev/null
  k -n storage wait job/hdfs-permissions --for=condition=Complete --timeout=900s >/dev/null \
    || die "HDFS permissions Job failed: kubectl -n storage logs job/hdfs-permissions"
  ok "HDFS permissions per component (stream, batch; deploy/security/hdfs-permissions-job.yaml)"
fi

# 3b. Hive Metastore (A3): catalog for jobs that opt in (sparkConf in deploy/hive/README.md); needs HDFS
run_if_exists deploy/hive/install.sh

# 4. Spark: HDFS client config for jobs, History Server (operator + ServiceAccount come from cluster-up)
sync_hadoop_conf
sync_spark_defaults
k apply -f "$DEPLOY_DIR/spark/history-server.yaml" >/dev/null
wait_for_rollout spark deployment/spark-history-server 600s

# 4b. Trino: SQL over the Iceberg tables (needs HDFS + the metastore, about 4 GiB). WITH_TRINO=0 leaves it out.
if [[ "${WITH_TRINO:-1}" == 1 ]]; then run_if_exists deploy/trino/install.sh; fi

# 5. Other members' components, only if present
run_if_exists deploy/cassandra/install.sh
if secure_mode && [[ -f "$DEPLOY_DIR/cassandra/install.sh" ]]; then bash "$DEPLOY_DIR/security/cassandra-auth.sh"; fi
# SECURE=1: monitoring/install.sh applies E's own policies (podSelector {} in spark, monitoring, storage). Any policy
# isolates the pods it selects, so on a fresh cluster those namespaces lost DNS, node/API-server traffic (the
# spark-operator webhook) and the A5 flows until step 6. Apply the full set first; step 6 re-applies it (idempotent).
if secure_mode; then bash "$DEPLOY_DIR/security/networkpolicies/apply.sh"; fi
run_if_exists deploy/monitoring/install.sh
run_if_exists deploy/ingest/install.sh

if [[ "$WITH_JOBS" == 1 ]]; then
  shopt -s nullglob
  jobs=("$DEPLOY_DIR"/spark/stream-*.yaml "$DEPLOY_DIR"/spark/speed/stream-*.yaml "$DEPLOY_DIR"/spark/batch-*.yaml)
  shopt -u nullglob
  if ((${#jobs[@]})); then
    for f in "${jobs[@]}"; do apply_pipeline_job "$f"; done
    # C4: scrape the market and alerts drivers too (needs the Prometheus Operator CRDs from monitoring/install.sh)
    if [[ -f "$DEPLOY_DIR/spark/speed/metrics.yaml" ]] && k get crd servicemonitors.monitoring.coreos.com >/dev/null 2>&1; then
      k apply -f "$DEPLOY_DIR/spark/speed/metrics.yaml" >/dev/null
      if secure_mode; then k apply -f "$DEPLOY_DIR/spark/speed/metrics-secure.yaml" >/dev/null
      else k delete -f "$DEPLOY_DIR/spark/speed/metrics-secure.yaml" --ignore-not-found >/dev/null; fi
    fi
  else
    SKIPPED+=("deploy/spark/stream-*.yaml, batch-*.yaml (none yet)")
  fi
else
  log "skipped Spark pipeline jobs (WITH_JOBS=1 to apply deploy/spark/stream-*.yaml and batch-*.yaml)"
fi

# 5a. Airflow takes over the batch schedules just applied (about 3 GiB). WITH_AIRFLOW=0 leaves them to the operator.
if [[ "$WITH_JOBS" == 1 && "${WITH_AIRFLOW:-1}" == 1 && "${WITH_TRINO:-1}" == 1 ]]; then run_if_exists deploy/airflow/install.sh; fi

# 5a2. Web API with its Redis cache, and the web app (about 0.5 GiB). WITH_WEB=0 leaves Streamlit as the only UI.
if [[ "${WITH_WEB:-1}" == 1 ]]; then
  run_if_exists deploy/api/install.sh
  run_if_exists deploy/web/install.sh
fi

# 5b. Autoscaling (T1, opt-in): metrics-server + Streamlit HPA; batch dynamic allocation was added at apply time
if scaling_mode; then bash "$DEPLOY_DIR/scaling/install.sh"; fi
# 5c. Avro (T5, opt-in): Schema Registry, registered subjects, Avro for the producers and the raw.* streams
if [[ "${WITH_AVRO:-0}" == 1 ]]; then bash "$DEPLOY_DIR/schema-registry/enable-avro.sh"; fi

# 6. NetworkPolicies last (SECURE=1): default deny + the allowed flows, once every component is in place.
if secure_mode; then bash "$DEPLOY_DIR/security/networkpolicies/apply.sh"; fi

((${#SKIPPED[@]} == 0)) || warn "skipped (not present yet): ${SKIPPED[*]}"
ok "deploy done in $(( $(date +%s) - start_all )) s (PROFILE=$PROFILE$(secure_mode && echo ", SECURE=1")). Next: make smoke"
