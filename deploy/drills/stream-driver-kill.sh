#!/usr/bin/env bash
# Drill: streaming driver killed mid-batch (owner A with C, A6; C3 owns the full exactly-once test).
#   kill the driver pod of APP (default stream-bronze) right after a micro-batch starts; the operator restarts the
#   application (restartPolicy Always) and the query resumes from its HDFS checkpoint.
#   measure: restart time, first new batch, duplicates and gaps in bronze (Kafka partition/offset) for today
# Usage: [APP=stream-bronze] [QUERY=stream_bronze_raw_trades] bash deploy/drills/stream-driver-kill.sh
. "$(dirname "$0")/lib-drill.sh"
APP="${APP:-stream-bronze}"
[[ "$APP" == stream-ohlcv ]] && QUERY="${QUERY:-stream_ohlcv_candles}" || QUERY="${QUERY:-stream_bronze_raw_trades}"

attempts() { k -n spark get sparkapplication "$APP" -o jsonpath='{.status.submissionAttempts}' 2>/dev/null; }
a0="$(attempts)"; b0="$(last_batch "$APP" "$QUERY")"
running_again() { [[ "$(attempts)" != "$a0" ]] && [[ "$(app_state "$APP")" == RUNNING* ]] && pod_ready spark "$APP-driver"; }
batch_after_restart() { local b; b="$(last_batch "$APP" "$QUERY")"; [[ -n "$b" ]]; }
say "before: $APP $(app_state "$APP"), last batch $b0"

# Mid-batch: wait until the driver logs a new batch, then kill it about half a trigger interval later.
start_batch="$b0"
for _ in $(seq 1 60); do [[ "$(last_batch "$APP" "$QUERY")" != "$start_batch" ]] && break; sleep 1; done
sleep 2
fault "kubectl delete pod $APP-driver (last batch $(last_batch "$APP" "$QUERY"))"
k -n spark delete pod "$APP-driver" --grace-period=0 --wait=false >/dev/null 2>&1
sleep 5
wait_until 600 "$APP RUNNING again (new submission attempt)" running_again
result "application restarted" "$(elapsed) s (attempts $a0 -> $(attempts))"
wait_until 600 "first micro-batch of the new driver" batch_after_restart
result "first batch after restart" "$(elapsed) s (batch $(last_batch "$APP" "$QUERY"))"
if [[ "$APP" == stream-bronze ]]; then
  check="$(spark_sql "SELECT count(*) - count(DISTINCT topic, partition, offset) AS dup FROM bronze_trades WHERE date = current_date()")"
  result "duplicate (topic,partition,offset) in bronze today" "${check:-query failed}"
  gaps="$(spark_sql "SELECT partition, max(offset) - min(offset) + 1 - count(DISTINCT offset) FROM bronze_trades WHERE date = current_date() AND topic = 'raw.trades' GROUP BY partition ORDER BY partition")"
  result "offset gaps per raw.trades partition" "$(tr '\n' ' ' <<<"${gaps:-query failed}")"
fi
print_results "Streaming driver killed ($APP)"
