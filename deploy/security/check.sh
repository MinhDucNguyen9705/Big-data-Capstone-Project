#!/usr/bin/env bash
# Security checks for SECURE=1 (owner A, A5). Each line: PASS/FAIL, what was tried, what happened.
#   Kafka   a client without credentials is refused; a producer cannot read raw.trades; a stream user can
#   NetPol  a pod in ingest cannot reach Cassandra 9042, but reaches Kafka 9093
#   RBAC    kubectl auth can-i for the ServiceAccounts in spark and ingest; ingest pods have no API token
#   Cassandra  default superuser login refused; reader can SELECT but not INSERT; writer has MODIFY on crypto
#   HDFS    `stream` cannot delete batch data (sticky /lake) nor write into /lake/silver; can write its own folder
# Consumer checks count consumed messages ("Processed a total of 1 messages"), not any output: a refused consumer
# also prints (the error) and exits 0.
# The audit-log check needs a cluster created with deploy/kind/audit-policy.yaml (see deploy/security/README.md).
set -uo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl jq
fails=0
result() {  # PASS|FAIL <check> <detail>
  printf '%-4s  %-58s %s\n' "$1" "$2" "$3"
  [[ "$1" == PASS ]] || fails=$((fails + 1))
}
expect() {  # <yes|no> <check> <command...>: PASS when the command succeeds (yes) or fails (no)
  local want=$1 name=$2 out rc; shift 2
  out="$("$@" 2>&1)"; rc=$?
  local got=no; ((rc == 0)) && got=yes
  local detail; detail="$(tr -d '\r' <<<"$out" | grep -m1 -oE 'Authoriz[a-zA-Z]*|SaslAuthentication[a-zA-Z]*|denied|refused|Unauthorized|not allowed|TimeoutException|timed out|Permission denied|[0-9]+ rows?' || true)"
  if [[ "$got" == "$want" ]]; then result PASS "$name" "${detail:-ok (exit $rc)}"; else result FAIL "$name" "exit $rc: $(tail -c 200 <<<"$out" | tr '\n' ' ')"; fi
}

kafka_secure || { echo "Kafka is not running the A5 security layer (SECURE=1); nothing to check"; exit 1; }
KB="$(kafka_boot)"

echo "== Kafka (TLS + SCRAM-SHA-512, ACLs)"
expect no "no credentials (TLS only) cannot list topics" \
  env KAFKA_CLI_USER=none bash -c ". '$DEPLOY_DIR/scripts/lib.sh'; kafka_cli timeout 60 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server $KB --command-config /tmp/client.properties --list | grep -q raw.trades"
expect no "PLAINTEXT port 9092 is closed" \
  bash -c ". '$DEPLOY_DIR/scripts/lib.sh'; kafka_cli sh -c 'timeout 10 bash -c \"</dev/tcp/crypto-kafka-bootstrap/9092\"'"
expect no "binance-producer cannot read raw.trades" \
  env KAFKA_CLI_USER=binance-producer bash -c ". '$DEPLOY_DIR/scripts/lib.sh'; kafka_cli timeout 90 \
    /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $KB --consumer.config /tmp/client.properties \
    --topic raw.trades --group binance-producer-acltest --max-messages 1 --timeout-ms 30000 2>&1 | grep 'Processed a total of 1 messages' >/dev/null"
expect yes "stream-bronze can read raw.trades (own group prefix)" \
  env KAFKA_CLI_USER=stream-bronze bash -c ". '$DEPLOY_DIR/scripts/lib.sh'; kafka_cli timeout 90 \
    /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $KB --consumer.config /tmp/client.properties \
    --topic raw.trades --group stream-bronze-acltest --max-messages 1 --timeout-ms 30000 2>&1 | grep 'Processed a total of 1 messages' >/dev/null"
expect no "stream-bronze cannot write alerts (only stream-ohlcv may)" \
  env KAFKA_CLI_USER=stream-bronze bash -c ". '$DEPLOY_DIR/scripts/lib.sh'; kafka_cli sh -c 'echo acltest | timeout 60 \
    /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server $KB --producer.config /tmp/client.properties \
    --topic alerts --request-required-acks all 2>&1 | grep -qiE \"authoriz|error\" && exit 1 || exit 0'"

echo "== NetworkPolicies"
probe() {  # <namespace> <host> <port>
  k -n "$1" run "np-probe-$RANDOM" --rm -i --restart=Never --quiet --image=busybox:1.36 \
    --overrides='{"spec":{"automountServiceAccountToken":false}}' -- \
    sh -c "nc -w 5 $2 $3 </dev/null >/dev/null 2>&1"
}
expect no "ingest -> cassandra.storage:9042 is blocked" probe ingest cassandra.storage 9042
expect yes "ingest -> crypto-kafka-bootstrap.kafka:9093 is allowed" probe ingest crypto-kafka-bootstrap.kafka 9093
expect no "ingest -> hdfs-namenode.storage:8020 is blocked" probe ingest hdfs-namenode.storage 8020
expect yes "spark -> hdfs-namenode.storage:8020 is allowed" probe spark hdfs-namenode.storage 8020

echo "== RBAC (kubectl auth can-i)"
can() { [[ "$(k auth can-i "$@" 2>/dev/null)" == yes ]]; }
expect yes "spark:spark (drivers) can create pods in spark" can create pods -n spark --as=system:serviceaccount:spark:spark
expect no "spark:spark cannot create pods in storage" can create pods -n storage --as=system:serviceaccount:spark:spark
expect no "spark:spark cannot read secrets in spark" can get secrets -n spark --as=system:serviceaccount:spark:spark
expect yes "spark:cryptopipe-streaming can create pods in spark" can create pods -n spark --as=system:serviceaccount:spark:cryptopipe-streaming
expect no "spark:cryptopipe-streaming cannot list nodes" can list nodes --as=system:serviceaccount:spark:cryptopipe-streaming
expect no "spark:default (executors) cannot create pods" can create pods -n spark --as=system:serviceaccount:spark:default
expect no "ingest:default cannot get pods" can get pods -n ingest --as=system:serviceaccount:ingest:default
tokens="$(k -n ingest get pods -o json | jq '[.items[] | select(.status.phase=="Running") | .spec.automountServiceAccountToken] | map(select(. != false)) | length')"
if [[ "$tokens" == 0 ]]; then result PASS "ingest pods run without a ServiceAccount token" "automountServiceAccountToken: false"
else result FAIL "ingest pods run without a ServiceAccount token" "$tokens running pod(s) still mount a token"; fi

echo "== Cassandra (PasswordAuthenticator, roles)"
cq() {  # <user> <secret> <CQL>: cqlsh inside cassandra-0 as <user>; password and CQL go over stdin (no argv)
  { k -n storage get secret "$2" -o jsonpath='{.data.password}' | base64 -d; printf '\n%s\n' "$3"; } \
    | k -n storage exec -i cassandra-0 -c cassandra -- bash -c 'read -r PW; cqlsh -u "$1" -p "$PW" -e "$(cat)"' _ "$1"
}
reader_insert_refused() {  # PASS only for an authorization error (not a syntax or connection error)
  # Output captured first: under pipefail a pipe would report cqlsh's own exit 2 for the refused statement.
  local out
  out="$(cq reader cassandra-reader "INSERT INTO crypto.alerts (symbol, day, event_ts, alert_id, type) VALUES
    ('ACL-TEST', '2000-01-01', '2000-01-01 00:00:00+0000', 'acl-test', 'acl');" 2>&1)"
  grep -q 'Unauthorized' <<<"$out"
}
writer_has_modify() { cql 'LIST ALL PERMISSIONS OF writer;' | grep -q MODIFY; }
expect no "default superuser cassandra/cassandra is refused" \
  k -n storage exec cassandra-0 -c cassandra -- cqlsh -u cassandra -p cassandra -e "SELECT now() FROM system.local;"
expect yes "reader can SELECT crypto.ohlcv_1m" cq reader cassandra-reader "SELECT symbol FROM crypto.ohlcv_1m LIMIT 1;"
expect yes "reader cannot INSERT into crypto.alerts (Unauthorized)" reader_insert_refused
expect yes "writer has MODIFY on keyspace crypto" writer_has_modify

echo "== HDFS permissions (simple auth, HADOOP_USER_NAME)"
hdfs_as() {  # <user> <hdfs dfs args...>
  local user=$1; shift
  k -n storage exec hdfs-namenode-0 -c namenode -- env HADOOP_USER_NAME="$user" HADOOP_ROOT_LOGGER=WARN,console hdfs dfs "$@"
}
hdfs_as batch -mkdir -p /lake/_perm_test >/dev/null 2>&1   # a batch-owned folder directly under the sticky /lake
expect no "stream cannot delete a batch folder in /lake (sticky bit)" hdfs_as stream -rm -r -skipTrash /lake/_perm_test
expect no "stream cannot write into /lake/silver" hdfs_as stream -touchz /lake/silver/_perm_test_stream
expect yes "stream can write its own /lake/bronze/trades" hdfs_as stream -touchz /lake/bronze/trades/_perm_test_stream
hdfs_as stream -rm -skipTrash /lake/bronze/trades/_perm_test_stream >/dev/null 2>&1
hdfs_as batch -rm -r -skipTrash /lake/_perm_test >/dev/null 2>&1
expect yes "stream can read /lake/silver (world-readable)" hdfs_as stream -ls /lake/silver

echo
((fails == 0)) && ok "all security checks passed" || die "$fails security check(s) failed"
