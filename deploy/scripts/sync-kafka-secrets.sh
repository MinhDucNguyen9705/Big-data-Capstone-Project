#!/usr/bin/env bash
# Copy Kafka credentials to the client namespaces (owner A, A5). Run by deploy-all.sh when SECURE=1.
#   * Strimzi's per-user Secret `<user>` (namespace kafka, key `password`) -> Secret `kafka-user-<user>` (keys
#     `username`, `password`) in the namespace of the component that uses it
#   * the cluster CA certificate (Secret crypto-cluster-ca-cert, key ca.crt) -> Secret `kafka-cluster-ca` in
#     ingest, spark and serving (clients verify the broker certificate with it)
# Values are piped through jq, never printed. Rerun after a user is recreated or the CA is renewed.
set -euo pipefail
. "$(dirname "$0")/lib.sh"
require_tools kubectl jq

# user -> namespace of the component that uses it (users.yaml in deploy/kafka/components/security)
declare -A USER_NS=(
  [binance-producer]=ingest [coinbase-producer]=ingest [pollers]=ingest
  [stream-bronze]=spark [stream-ohlcv]=spark [batch]=spark
  [serving]=serving
  [platform-tools]=spark                       # the Spark sample job of make smoke
)

copy_secret() {  # <name in kafka> <target namespace> <target name> <jq filter producing .data>
  k -n kafka get secret "$1" -o json \
    | jq --arg ns "$2" --arg name "$3" "{apiVersion: \"v1\", kind: \"Secret\", type: \"Opaque\",
        metadata: {name: \$name, namespace: \$ns,
                   labels: {\"app.kubernetes.io/part-of\": \"crypto-pipeline\", \"app.kubernetes.io/managed-by\": \"sync-kafka-secrets\"}},
        data: ($4)}" \
    | k apply -f - >/dev/null
}

for user in "${!USER_NS[@]}"; do
  k -n kafka wait kafkauser "$user" --for=condition=Ready --timeout=300s >/dev/null \
    || die "KafkaUser $user is not Ready (is the user operator running?)"
  copy_secret "$user" "${USER_NS[$user]}" "kafka-user-$user" \
    "{username: (\"$user\" | @base64), password: .data.password}"
done
ok "synced ${#USER_NS[@]} Kafka user Secrets (kafka-user-<user>) to ingest, spark, serving"

for ns in ingest spark serving; do
  copy_secret crypto-cluster-ca-cert "$ns" kafka-cluster-ca '{"ca.crt": .data["ca.crt"]}'
done
ok "synced the Kafka cluster CA (Secret kafka-cluster-ca, key ca.crt) to ingest, spark, serving"
