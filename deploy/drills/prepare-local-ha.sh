#!/usr/bin/env bash
# Switch a running PROFILE=local cluster to PROFILE=local-ha for the drills (owner A, A6). Keeps all data.
#   1. Kafka: add the broker-only pool (nodes 1, 2) and RF 3 / min.insync.replicas 2 (overlays/local-ha)
#   2. move every existing partition to 3 replicas with kafka-reassign-partitions: the contract topics and
#      __consumer_offsets (with min.insync.replicas 2 an RF 1 offsets topic would make group commits fail).
#      This must happen BEFORE the RF 3 KafkaTopic specs are applied: the topic operator cannot change RF itself
#      (that needs Cruise Control) and would mark the topics NotReady.
#   3. make deploy PROFILE=local-ha (RF 3 topic specs, 3rd DataNode, dfs.replication 3, the rest unchanged)
#   4. raise HDFS replication to 3 for the data the drills exercise (streams' bronze + checkpoints, silver);
#      the 20 GB archive folders stay at 1 to save disk (set SETREP_ALL=1 to include them)
# Usage: bash deploy/drills/prepare-local-ha.sh      (then: PROFILE=local-ha for every make target)
. "$(dirname "$0")/lib-drill.sh"
[[ "$PROFILE" == local-ha ]] || { export PROFILE=local-ha; log "using PROFILE=local-ha"; }
KB="$(kafka_boot)" CFG=/tmp/client.properties

log "1. Kafka: 3 brokers"
overlay=local-ha; secure_mode && overlay=local-ha-secure
k apply -k "$DEPLOY_DIR/kafka/overlays/$overlay" >/dev/null
for b in 1 2; do wait_until 900 "broker $b Ready" pod_ready kafka "crypto-brokers-$b"; done
k -n kafka wait kafka/crypto --for=condition=Ready --timeout=900s >/dev/null
ok "3 brokers Ready"

log "2. reassign partitions to RF 3"
topics="$(kafka_cli /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$KB" --command-config "$CFG" --describe 2>/dev/null \
  | awk '/PartitionCount/ {for (i=1;i<=NF;i++) {if ($i=="Topic:") t=$(i+1); if ($i=="PartitionCount:") p=$(i+1); if ($i=="ReplicationFactor:") r=$(i+1)}; if (r < 3) print t, p}')"
if [[ -z "$topics" ]]; then
  ok "every topic already has RF >= 3"
else
  plan="$(awk 'BEGIN {printf "{\"version\":1,\"partitions\":["} {for (p=0; p<$2; p++) {printf "%s{\"topic\":\"%s\",\"partition\":%d,\"replicas\":[%d,%d,%d]}", (n++ ? "," : ""), $1, p, p%3, (p+1)%3, (p+2)%3}} END {print "]}"}' <<<"$topics")"
  log "topics below RF 3: $(awk '{printf "%s(%s) ", $1, $2}' <<<"$topics")"
  kafka_cli sh -c "echo '$plan' > /tmp/plan.json && /opt/kafka/bin/kafka-reassign-partitions.sh --bootstrap-server $KB \
    --command-config $CFG --reassignment-json-file /tmp/plan.json --execute --throttle 50000000" | tail -2
  for _ in $(seq 1 180); do   # up to 30 min
    out="$(kafka_cli sh -c "echo '$plan' > /tmp/plan.json && /opt/kafka/bin/kafka-reassign-partitions.sh --bootstrap-server $KB \
      --command-config $CFG --reassignment-json-file /tmp/plan.json --verify --preserve-throttles" 2>/dev/null)"
    grep -q 'is still in progress' <<<"$out" || break
    sleep 10
  done
  kafka_cli sh -c "echo '$plan' > /tmp/plan.json && /opt/kafka/bin/kafka-reassign-partitions.sh --bootstrap-server $KB \
    --command-config $CFG --reassignment-json-file /tmp/plan.json --verify" 2>/dev/null | tail -2   # also removes throttles
  kafka_cli /opt/kafka/bin/kafka-leader-election.sh --bootstrap-server "$KB" --admin.config "$CFG" \
    --election-type PREFERRED --all-topic-partitions >/dev/null 2>&1 || true
  ok "partitions reassigned to 3 replicas, preferred leaders elected"
fi

log "3. make deploy PROFILE=local-ha"
bash "$DEPLOY_DIR/scripts/deploy-all.sh"

log "4. HDFS replication 3 for the drills' data"
targets="/lake/_checkpoints /lake/bronze/trades /lake/bronze/klines /lake/silver /spark-events"
[[ "${SETREP_ALL:-0}" == 1 ]] && targets="/lake"
hdfs_admin dfs -setrep -R 3 $targets >/dev/null
ok "setrep 3 on $targets (re-replication runs in the background; datanode-down.sh waits for 0 under-replicated)"
