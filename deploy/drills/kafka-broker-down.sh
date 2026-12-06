#!/usr/bin/env bash
# Drill: one Kafka broker down under load (owner A, A6). PROFILE=local-ha (3 brokers, RF 3, min.insync.replicas 2).
#   1. topic tmp.drill-broker (RF 3, 6 partitions); a producer with acks=all and retries writes RATE msg/s for DURATION s
#   2. at T=FAULT_AT s, delete broker pod crypto-brokers-<BROKER> (default 2: broker-only, the KRaft controller on
#      node 0 is not hit)
#   3. measure: ISR shrink, broker Ready, ISR full again, producer errors, live producers' delivery errors,
#      messages lost = records acknowledged by the producer - records in the topic (expected 0 with acks=all + ISR 2)
# Usage: [RATE=2000] [DURATION=180] [FAULT_AT=45] [BROKER=2] bash deploy/drills/kafka-broker-down.sh
. "$(dirname "$0")/lib-drill.sh"
RATE="${RATE:-2000}" DURATION="${DURATION:-180}" FAULT_AT="${FAULT_AT:-45}" BROKER="${BROKER:-2}"
TOPIC=tmp.drill-broker POD="crypto-brokers-$BROKER" KB="$(kafka_boot)" CFG=/tmp/client.properties
pod_ready kafka "$POD" || die "$POD is not Ready: this drill needs PROFILE=local-ha (3 brokers)"
records=$(( RATE * DURATION ))

tool() { kafka_cli "$@" 2>/dev/null; }
under_replicated() {  # number of under-replicated partitions of the drill topic
  tool /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$KB" --command-config "$CFG" --describe \
    --topic "$TOPIC" --under-replicated-partitions | grep -c 'Partition:'
}
isr_shrunk() { [[ "$(under_replicated)" -gt 0 ]]; }
isr_full() { [[ "$(under_replicated)" -eq 0 ]]; }
delivery_errors() {  # sum of crypto_ingest_delivery_errors_total over the live producers
  local s=0 p v
  for p in $(k -n ingest get pods -l app.kubernetes.io/component=producer -o name 2>/dev/null); do
    v="$(k -n ingest exec "${p#pod/}" -- python3 -c 'import urllib.request as u; print(u.urlopen("http://localhost:8000/metrics").read().decode())' 2>/dev/null \
      | awk '/^crypto_ingest_delivery_errors_total/ {s+=$2} END {print s+0}')"
    s=$(( s + ${v:-0} ))
  done
  echo "$s"
}

say "setup: topic $TOPIC RF 3, min.insync.replicas 2; $records records at $RATE/s, acks=all"
tool /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$KB" --command-config "$CFG" --delete --topic "$TOPIC" >/dev/null
sleep 3
tool /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$KB" --command-config "$CFG" --create --topic "$TOPIC" \
  --partitions 6 --replication-factor 3 --config min.insync.replicas=2 >/dev/null || die "cannot create $TOPIC"
errors_before="$(delivery_errors)"

# Producer in the background; its summary line (records sent, errors) is parsed at the end.
out="$(mktemp)"
kafka_cli sh -c "/opt/kafka/bin/kafka-producer-perf-test.sh --topic $TOPIC --num-records $records --record-size 200 \
  --throughput $RATE --producer.config $CFG --producer-props bootstrap.servers=$KB acks=all retries=2147483647 \
  delivery.timeout.ms=120000 enable.idempotence=true 2>&1" >"$out" 2>&1 &
producer=$!
sleep "$FAULT_AT"

fault "kubectl delete pod $POD (broker $BROKER)"
k -n kafka delete pod "$POD" --wait=false >/dev/null
wait_until 60 "ISR shrank (under-replicated partitions > 0)" isr_shrunk || true
wait_until 600 "broker $BROKER pod Ready again" pod_ready kafka "$POD"
result "broker pod back (Ready)" "$(elapsed) s"
wait_until 600 "ISR full again (0 under-replicated partitions)" isr_full
result "ISR full again" "$(elapsed) s"

wait "$producer"
summary="$(grep -E 'records sent' "$out" | tail -1)"
perr="$(grep -cE 'ERROR|Exception' "$out")"
say "producer: $summary"
acked="$(grep -oE '^[0-9]+ records sent' <<<"$summary" | awk '{print $1}')"
in_topic="$(tool /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$KB" --command-config "$CFG" --topic "$TOPIC" --time -1 \
  | awk -F: '{s+=$3} END {print s+0}')"
result "records acknowledged / in topic" "${acked:-?} / $in_topic"
result "messages lost" "$(( ${acked:-0} - in_topic ))"
result "producer error lines" "$perr (retried: acks=all, idempotent)"
result "live producers' delivery errors" "$(( $(delivery_errors) - errors_before )) during the drill"
result "producer latency" "$(grep -oE '[0-9.]+ ms avg latency, [0-9.]+ ms max latency' <<<"$summary")"
tool /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$KB" --command-config "$CFG" --delete --topic "$TOPIC" >/dev/null
rm -f "$out"
print_results "Kafka broker down under load"
