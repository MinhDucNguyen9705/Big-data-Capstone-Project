#!/usr/bin/env bash
# T7 drill: a whole host down (crypto-k3s-3: Kafka broker 2 + HDFS DataNode + Alloy), hard power-off, no shutdown.
# Runs the T4 drill library (deploy/drills/lib-drill.sh) against the K3s cluster (PROFILE=k3s).
#   1. topic tmp.drill-host (RF 3, min ISR 2, 6 partitions); kafka-producer-perf-test acks=all RATE msg/s for DURATION s
#   2. T=FAULT_AT: echo o > /proc/sysrq-trigger on the host (instant power-off)
#   3. measure: node NotReady, ISR shrink, producer acked vs in topic, live producers' delivery errors, stream batches,
#      HDFS live DataNodes / dead / under-replicated blocks, then (after HOLD s) start the VM and time the recovery
#   4. bronze raw.trades today: duplicates and offset gaps over all partitions (exactly-once across the fault)
# Usage: [HOST=crypto-k3s-3] [RATE=1000] [DURATION=900] [FAULT_AT=60] [HOLD=720] bash host-down.sh
export PROFILE=k3s
cd ~/wt-T7
. deploy/drills/lib-drill.sh
HOST="${HOST:-crypto-k3s-3}" RATE="${RATE:-1000}" DURATION="${DURATION:-900}" FAULT_AT="${FAULT_AT:-60}" HOLD="${HOLD:-720}"
ZONE="${ZONE:-asia-southeast1-b}" TOPIC=tmp.drill-host KB="$(kafka_boot)" CFG=/tmp/client.properties
records=$(( RATE * DURATION ))
tool() { kafka_cli "$@" 2>/dev/null; }
urp() { tool /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$KB" --command-config "$CFG" --describe \
          --topic "$1" --under-replicated-partitions | grep -c 'Partition:'; }
node_status() { k get node "$HOST" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null; }
node_notready() { [[ "$(node_status)" != True ]]; }
node_ready() { [[ "$(node_status)" == True ]]; }
dn_live() { hdfs_admin dfsadmin -report 2>/dev/null | awk -F'[()]' '/^Live datanodes/ {print $2}'; }
dn_dead() { hdfs_admin dfsadmin -report 2>/dev/null | awk -F'[()]' '/^Dead datanodes/ {d=$2} END {print d+0}'; }
under_blocks() { hdfs_admin dfsadmin -report 2>/dev/null | awk -F': ' '/Under replicated blocks/ {print $2+0; exit}'; }
delivery_errors() {
  local s=0 p v
  for p in $(k -n ingest get pods -l app.kubernetes.io/component=producer -o name 2>/dev/null); do
    v="$(k -n ingest exec "${p#pod/}" -- python3 -c 'import urllib.request as u; print(u.urlopen("http://localhost:8000/metrics").read().decode())' 2>/dev/null \
      | awk '/^crypto_ingest_delivery_errors_total/ {s+=$2} END {print s+0}')"
    s=$(( s + ${v:-0} ))
  done; echo "$s"
}
isr_shrunk() { [[ "$(urp $TOPIC)" -gt 0 ]]; }
raw_isr_full() { [[ "$(urp raw.trades)" -eq 0 ]]; }
dn_dead_ge1() { [[ "$(dn_dead)" -ge 1 ]]; }
dn_live_3() { [[ "$(dn_live)" -eq 3 ]]; }
no_under_blocks() { [[ "$(under_blocks)" -eq 0 ]]; }
snapshot() {  # one line of state
  say "state: node=$(node_status) urp(tmp)=$(urp $TOPIC) urp(raw.trades)=$(urp raw.trades) dn_live=$(dn_live) dn_dead=$(dn_dead) under_blocks=$(under_blocks) bronze_batch=$(last_batch stream-bronze stream_bronze_raw_trades) ohlcv=$(app_state stream-ohlcv)"
}

node_ready || die "$HOST is not Ready"
say "setup: $HOST runs: $(k get pods -A -o wide --field-selector spec.nodeName=$HOST --no-headers | awk '{printf "%s/%s ", $1, $2}')"
say "setup: topic $TOPIC RF 3 min ISR 2; $records records at $RATE/s, acks=all, idempotent"
tool /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$KB" --command-config "$CFG" --delete --topic "$TOPIC" >/dev/null; sleep 3
tool /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$KB" --command-config "$CFG" --create --topic "$TOPIC" \
  --partitions 6 --replication-factor 3 --config min.insync.replicas=2 >/dev/null || die "cannot create $TOPIC"
k cordon "$HOST" >/dev/null   # the drill's own load-producer pod must not land on the host that goes down
errors_before="$(delivery_errors)"; snapshot
out="$(mktemp)"
kafka_cli sh -c "/opt/kafka/bin/kafka-producer-perf-test.sh --topic $TOPIC --num-records $records --record-size 200 \
  --throughput $RATE --producer.config $CFG --producer-props bootstrap.servers=$KB acks=all retries=2147483647 \
  delivery.timeout.ms=300000 enable.idempotence=true 2>&1" >"$out" 2>&1 &
producer=$!
sleep "$FAULT_AT"

fault "power off $HOST (sysrq o: no shutdown, like a host crash)"
gcloud compute ssh "$HOST" --zone "$ZONE" --quiet --command 'sudo sh -c "echo 1 > /proc/sys/kernel/sysrq; echo o > /proc/sysrq-trigger"' >/dev/null 2>&1 &
wait_until 120 "ISR shrank on $TOPIC" isr_shrunk || true
wait_until 180 "node $HOST NotReady" node_notready; result "node NotReady after" "$(elapsed) s"
for i in 1 2 3; do sleep 60; snapshot; done
if wait_until "$HOLD" "NameNode declares the DataNode dead" dn_dead_ge1; then result "DataNode declared dead after" "$(elapsed) s"
else result "DataNode declared dead after" "not within HOLD=$HOLD s"; fi
snapshot
result "under-replicated blocks (host down)" "$(under_blocks)"
while (( $(date +%s) - ${T0%.*} < HOLD )); do sleep 30; done; snapshot

say "starting $HOST again"; gcloud compute instances start "$HOST" --zone "$ZONE" --quiet >/dev/null 2>&1
k uncordon "$HOST" >/dev/null   # its StatefulSet pods (broker 2, DataNode) are bound to it by their local volumes
wait_until 600 "node $HOST Ready" node_ready; result "host back: node Ready after" "$(elapsed) s"
wait_until 600 "broker 2 Ready" pod_ready kafka crypto-brokers-2; result "broker 2 Ready after" "$(elapsed) s"
wait_until 900 "ISR full on raw.trades" raw_isr_full
result "raw.trades ISR full after" "$(elapsed) s"
wait_until 900 "3 live DataNodes" dn_live_3; result "3 DataNodes live after" "$(elapsed) s"
wait_until 1800 "0 under-replicated blocks" no_under_blocks
result "0 under-replicated blocks after" "$(elapsed) s"

wait "$producer"
summary="$(grep -E 'records sent' "$out" | tail -1)"; say "producer: $summary"
acked="$(grep -oE '^[0-9]+ records sent' <<<"$summary" | awk '{print $1}')"
in_topic="$(tool /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$KB" --command-config "$CFG" --topic "$TOPIC" --time -1 | awk -F: '{s+=$3} END {print s+0}')"
result "records acknowledged / in topic" "${acked:-?} / $in_topic"
result "messages lost" "$(( ${acked:-0} - in_topic ))"
result "producer error lines" "$(grep -cE 'ERROR|Exception' "$out")"
result "producer latency" "$(grep -oE '[0-9.]+ ms avg latency, [0-9.]+ ms max latency' <<<"$summary")"
result "live producers' delivery errors" "$(( $(delivery_errors) - errors_before )) during the drill"
result "streams after" "bronze $(app_state stream-bronze), ohlcv $(app_state stream-ohlcv), market $(app_state stream-market), alerts $(app_state stream-alerts)"
gaps="$(spark_sql "SELECT sum(n - nd), sum(mx - mn + 1 - nd) FROM (SELECT partition, count(*) n, count(DISTINCT offset) nd, max(offset) mx, min(offset) mn FROM bronze_trades WHERE date = current_date() GROUP BY partition)")"
result "bronze raw.trades today: dups|gaps" "${gaps:-query failed}"
tool /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$KB" --command-config "$CFG" --delete --topic "$TOPIC" >/dev/null
rm -f "$out"
print_results "host down ($HOST, K3s 3 hosts)"
