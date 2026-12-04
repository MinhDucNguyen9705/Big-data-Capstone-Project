#!/usr/bin/env bash
# Cassandra authentication and roles for SECURE=1 (owner A with E, A5). Idempotent. Run by deploy-all.sh.
#   1. Secrets (random passwords, created once, never printed): storage/cassandra-{admin,writer,reader}; copies:
#      spark/cassandra-writer (streams, batch views), serving/ + monitoring/cassandra-reader (serving, Grafana)
#   2. Secret cassandra-admin switches the StatefulSet to PasswordAuthenticator + CassandraAuthorizer
#      (deploy/cassandra/statefulset.yaml reads it as an optional Secret); restart Cassandra if it isn't on yet
#   3. roles: admin (superuser, replaces the default `cassandra` login, which is disabled), writer (MODIFY + SELECT
#      on keyspace crypto), reader (SELECT on crypto); system_auth replicated to every node of the data center
# CQL with passwords goes to cqlsh on stdin inside the pod, so passwords are not on any command line.
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl jq

secret_value() { k -n "$1" get secret "$2" -o jsonpath="{.data.$3}" | base64 -d; }
ensure_secret() {  # <name> <username>
  k -n storage get secret "$1" >/dev/null 2>&1 && return
  k -n storage create secret generic "$1" --from-literal=username="$2" \
    --from-literal=password="$(head -c 24 /dev/urandom | base64 | tr -d '/+=' | head -c 32)" >/dev/null
  ok "Secret $1 created (storage)"
}
copy_secret() {  # <name> <namespace>
  k -n storage get secret "$1" -o json \
    | jq --arg ns "$2" '{apiVersion, kind, type, data, metadata: {name: .metadata.name, namespace: $ns,
        labels: {"app.kubernetes.io/part-of": "crypto-pipeline", "app.kubernetes.io/managed-by": "cassandra-auth"}}}' \
    | k apply -f - >/dev/null
}

ensure_secret cassandra-admin admin
ensure_secret cassandra-writer writer
ensure_secret cassandra-reader reader
copy_secret cassandra-writer spark
for ns in serving monitoring; do k get namespace "$ns" >/dev/null 2>&1 && copy_secret cassandra-reader "$ns"; done
ok "Cassandra role Secrets synced (writer -> spark, reader -> serving, monitoring)"

# 2. Auth on? The running pod has CASSANDRA_ADMIN_PASSWORD only when it started after the Secret existed.
if ! k -n storage exec cassandra-0 -c cassandra -- bash -c '[ -n "${CASSANDRA_ADMIN_PASSWORD:-}" ]' 2>/dev/null; then
  log "restarting Cassandra to switch on PasswordAuthenticator + CassandraAuthorizer"
  k -n storage delete pod cassandra-0 --wait=true >/dev/null
fi
wait_for_rollout storage statefulset/cassandra 1000s

# 3. Roles. Bootstrap admin with the default superuser if admin cannot log in yet.
nodes="$(k -n storage get statefulset cassandra -o jsonpath='{.spec.replicas}')"
dc="$(k -n storage get statefulset cassandra -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="CASSANDRA_DC")].value}')"
admin_pw="$(secret_value storage cassandra-admin password)"
writer_pw="$(secret_value storage cassandra-writer password)"
reader_pw="$(secret_value storage cassandra-reader password)"
cqlsh_stdin() {  # <login user> <login password variable name in the pod or literal> ; CQL on stdin
  k -n storage exec -i cassandra-0 -c cassandra -- bash -c "cqlsh -u '$1' -p \"$2\" 2>&1"
}
if ! echo "SELECT release_version FROM system.local;" | cqlsh_stdin admin '$CASSANDRA_ADMIN_PASSWORD' >/dev/null; then
  log "creating role admin (logging in with the default superuser)"
  printf "CREATE ROLE IF NOT EXISTS admin WITH PASSWORD = '%s' AND SUPERUSER = true AND LOGIN = true;\n" "$admin_pw" \
    | cqlsh_stdin cassandra cassandra | grep -v '^$' || true
fi
cql_out="$(mktemp)"
printf "%s\n" \
  "ALTER KEYSPACE system_auth WITH replication = {'class': 'NetworkTopologyStrategy', '$dc': $nodes};" \
  "ALTER ROLE admin WITH PASSWORD = '$admin_pw';" \
  "CREATE ROLE IF NOT EXISTS writer WITH PASSWORD = '$writer_pw' AND LOGIN = true;" \
  "ALTER ROLE writer WITH PASSWORD = '$writer_pw';" \
  "GRANT MODIFY ON KEYSPACE crypto TO writer;" \
  "GRANT SELECT ON KEYSPACE crypto TO writer;" \
  "CREATE ROLE IF NOT EXISTS reader WITH PASSWORD = '$reader_pw' AND LOGIN = true;" \
  "ALTER ROLE reader WITH PASSWORD = '$reader_pw';" \
  "GRANT SELECT ON KEYSPACE crypto TO reader;" \
  "ALTER ROLE cassandra WITH PASSWORD = '$(head -c 24 /dev/urandom | base64 | tr -d '/+=')' AND SUPERUSER = false AND LOGIN = false;" \
  | cqlsh_stdin admin '$CASSANDRA_ADMIN_PASSWORD' >"$cql_out" || true
unset admin_pw writer_pw reader_pw
# cqlsh goes on after a failed statement and exits 0: fail on any server error instead of printing ok.
grep -vE '^$|Warnings|replication factor|password on the command line|credentials file|CQL_HISTORY' "$cql_out" || true
grep -q 'Error from server' "$cql_out" && { rm -f "$cql_out"; die "Cassandra role setup failed (CQL error above)"; }
rm -f "$cql_out"
ok "Cassandra roles: admin (superuser), writer (MODIFY+SELECT crypto), reader (SELECT crypto); default login disabled"
