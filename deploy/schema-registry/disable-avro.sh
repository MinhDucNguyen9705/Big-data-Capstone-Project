#!/usr/bin/env bash
# Back to JSON after enable-avro.sh (owner A, T5). Producers first; the streams keep decoding Avro until they have
# read every Avro record still in the topics (their decoder passes JSON through), then they switch too.
# The registry and its subjects stay (harmless; delete with kubectl delete -k deploy/schema-registry).
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl python3

AVRO_STREAMS="${AVRO_STREAMS:-stream-bronze stream-ohlcv}"
AVRO_PRODUCERS="${AVRO_PRODUCERS:-binance-producer coinbase-producer}"
DRAIN_SECONDS="${DRAIN_SECONDS:-180}"   # > the 1-minute bronze trigger, so the last Avro records are consumed

for deploy in $AVRO_PRODUCERS; do
  k -n ingest set env "deployment/$deploy" CRYPTO_KAFKA_VALUE_FORMAT- >/dev/null
  wait_for_rollout ingest "deployment/$deploy" 300s
done
ok "producers write JSON again; letting the streams drain the Avro records for ${DRAIN_SECONDS}s"
sleep "$DRAIN_SECONDS"
for app in $AVRO_STREAMS; do
  k -n spark get sparkapplication "$app" >/dev/null 2>&1 || continue
  k -n spark get sparkapplication "$app" -o json | python3 -c '
import json, sys
app = json.load(sys.stdin)
for role in ("driver", "executor"):
    spec = app["spec"].get(role, {})
    spec["env"] = [e for e in spec.get("env", []) if e.get("name") != "CRYPTO_KAFKA_VALUE_FORMAT"]
app.pop("status", None)
json.dump(app, sys.stdout)' | k replace -f - >/dev/null
  ok "$app back to the ConfigMap format (json)"
done
