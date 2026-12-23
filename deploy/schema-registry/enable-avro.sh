#!/usr/bin/env bash
# Opt-in Avro on the live topics (owner A, T5; registry owner B): WITH_AVRO=1 make deploy runs this, or run it alone.
#   1. Schema Registry (Apicurio, Confluent-compatible API) + its journal topic: deploy/schema-registry
#   2. register the committed .avsc as <topic>-value subjects, BACKWARD (register-job.yaml)
#   3. CRYPTO_KAFKA_VALUE_FORMAT=avro for the consumers of raw.trades / raw.klines first (stream-bronze,
#      stream-ohlcv: their decoder also passes through the JSON already in the topics), then for the producers
#      (binance-producer, coinbase-producer). Pollers, ref.* topics, alerts and batch jobs stay JSON.
# The setting is an `env` entry on those four workloads, which wins over the shared ConfigMap. Like SECURE=1 it is
# not undone by a later `make deploy` without the flag: switch back with deploy/schema-registry/disable-avro.sh.
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl python3

secure_mode && die "Avro + SECURE=1 is not wired yet: the registry uses the PLAINTEXT listener (registry.yaml)"
AVRO_STREAMS="${AVRO_STREAMS:-stream-bronze stream-ohlcv}"
AVRO_PRODUCERS="${AVRO_PRODUCERS:-binance-producer coinbase-producer}"

log "Schema Registry"
k apply -k "$DEPLOY_DIR/schema-registry" >/dev/null
k -n kafka wait kafkatopic/kafkasql-journal --for=condition=Ready --timeout=300s >/dev/null
wait_for_rollout kafka deployment/schema-registry 600s

log "register the contract schemas"
k -n ingest delete job schema-register --ignore-not-found --wait=true >/dev/null
k apply -f "$DEPLOY_DIR/schema-registry/register-job.yaml" >/dev/null
k -n ingest wait job/schema-register --for=condition=Complete --timeout=300s >/dev/null \
  || { k -n ingest logs job/schema-register || true; die "schema registration failed"; }
k -n ingest logs job/schema-register | sed 's/^/    /'

# set_spark_env <app> <value|"">: env CRYPTO_KAFKA_VALUE_FORMAT on driver and executor ("" removes it). The
# operator resubmits a SparkApplication whose spec changed; the stream resumes from its checkpoint.
set_spark_env() {
  k -n spark get sparkapplication "$1" -o json | python3 -c '
import json, sys
app, value = json.load(sys.stdin), sys.argv[1]
for role in ("driver", "executor"):
    spec = app["spec"].setdefault(role, {})
    env = [e for e in spec.get("env", []) if e.get("name") != "CRYPTO_KAFKA_VALUE_FORMAT"]
    if value:
        env.append({"name": "CRYPTO_KAFKA_VALUE_FORMAT", "value": value})
    spec["env"] = env
app.pop("status", None)
json.dump(app, sys.stdout)' "$2" | k replace -f - >/dev/null
}

for app in $AVRO_STREAMS; do
  if k -n spark get sparkapplication "$app" >/dev/null 2>&1; then
    set_spark_env "$app" avro
    ok "$app reads Avro (and still passes JSON through)"
  else
    warn "SparkApplication $app not deployed (WITH_JOBS=1): skipped"
  fi
done
for deploy in $AVRO_PRODUCERS; do
  k -n ingest set env "deployment/$deploy" CRYPTO_KAFKA_VALUE_FORMAT=avro >/dev/null
  wait_for_rollout ingest "deployment/$deploy" 300s
done
ok "producers write Avro (Confluent framing, subjects <topic>-value). Back to JSON: deploy/schema-registry/disable-avro.sh"
