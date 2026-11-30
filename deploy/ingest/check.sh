#!/usr/bin/env bash
# Owner: B, A3. PASS when each producer is Ready and has handed messages to Kafka without delivery errors.
# Reads the producers' own Prometheus counters (kafka_io.MESSAGES_SENT / DELIVERY_ERRORS) inside the pods.
# Usage: deploy/ingest/check.sh   (WAIT=120 seconds to wait for the first messages)
set -euo pipefail
. "$(dirname "$0")/../scripts/lib.sh"
require_tools kubectl
WAIT="${WAIT:-120}"

metric_sum() {  # deployment metric-name -> sum over all label sets (0 when absent)
  k -n ingest exec "deploy/$1" -- python -c "
import urllib.request
total = 0.0
for line in urllib.request.urlopen('http://127.0.0.1:8000/metrics', timeout=5).read().decode().splitlines():
    if line.startswith('$2{') or line.startswith('$2 '):
        total += float(line.rsplit(' ', 1)[1])
print(int(total))" 2>/dev/null || echo 0
}

failed=0
for d in binance-producer coinbase-producer; do
  if ! k -n ingest rollout status "deployment/$d" --timeout=60s >/dev/null 2>&1; then
    warn "FAIL $d: not Ready"; failed=1; continue
  fi
  sent=0; deadline=$((SECONDS + WAIT))
  while (( SECONDS < deadline )); do
    sent="$(metric_sum "$d" crypto_ingest_messages_sent_total)"
    (( sent > 0 )) && break
    sleep 10
  done
  errors="$(metric_sum "$d" crypto_ingest_delivery_errors_total)"
  dlq="$(metric_sum "$d" crypto_ingest_dlq_total)"
  if (( sent > 0 && errors == 0 )); then
    ok "PASS $d: $sent messages sent, $dlq to DLQ, 0 delivery errors"
  else
    warn "FAIL $d: $sent messages sent, $errors delivery errors (kubectl -n ingest logs deploy/$d)"; failed=1
  fi
done

for cj in coingecko-poller fear-greed-poller; do
  if k -n ingest get cronjob "$cj" >/dev/null 2>&1; then
    last="$(k -n ingest get cronjob "$cj" -o jsonpath='{.status.lastSuccessfulTime}')"
    ok "cronjob $cj present (last success: ${last:-never; install.sh starts one Job per CronJob})"
  else
    warn "FAIL cronjob $cj missing"; failed=1
  fi
done
exit "$failed"
