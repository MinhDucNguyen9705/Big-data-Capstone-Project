#!/usr/bin/env bash
# Drill: HDFS NameNode pod down (owner A, A6). Single NameNode (no HA): HDFS is unavailable until it is back.
#   measure: NameNode Ready, safe mode off, stream apps (failures, restarts), time until both streams commit a new
#   micro-batch, data loss (expected none: the streams resume from their HDFS checkpoints at the next batch id)
# Usage: bash deploy/drills/namenode-down.sh
. "$(dirname "$0")/lib-drill.sh"

safemode_off() { hdfs_admin dfsadmin -safemode get 2>/dev/null | grep -q 'OFF'; }
nn_ready() { pod_ready storage hdfs-namenode-0; }
streams() { echo "bronze=$(app_state stream-bronze) ohlcv=$(app_state stream-ohlcv)"; }
b_bronze="$(last_batch stream-bronze stream_bronze_raw_trades)"; b_ohlcv="$(last_batch stream-ohlcv stream_ohlcv_candles)"
bronze_moved() { local b; b="$(last_batch stream-bronze stream_bronze_raw_trades)"; [[ -n "$b" && "$b" != "$b_bronze" ]]; }
ohlcv_moved() { local b; b="$(last_batch stream-ohlcv stream_ohlcv_candles)"; [[ -n "$b" && "$b" != "$b_ohlcv" ]]; }
before_streams="$(streams)"
say "before: last batch stream_bronze_raw_trades=$b_bronze stream_ohlcv_candles=$b_ohlcv, $before_streams"

fault "kubectl delete pod hdfs-namenode-0"
k -n storage delete pod hdfs-namenode-0 --wait=false >/dev/null
sleep 5
wait_until 600 "NameNode pod Ready" nn_ready
result "NameNode Ready" "$(elapsed) s"
wait_until 600 "NameNode out of safe mode" safemode_off
result "HDFS writable (safe mode off)" "$(elapsed) s"
say "streams now: $(streams)"
wait_until 900 "stream_bronze committed a new batch" bronze_moved && result "stream-bronze resumed" "$(elapsed) s (batch $(last_batch stream-bronze stream_bronze_raw_trades))"
wait_until 900 "stream_ohlcv committed a new batch" ohlcv_moved && result "stream-ohlcv resumed" "$(elapsed) s (batch $(last_batch stream-ohlcv stream_ohlcv_candles))"
result "stream apps before / after" "$before_streams / $(streams)"
# Data loss: Kafka offsets in bronze must be contiguous per partition (checkpoint replay = no gap, no duplicate).
gaps="$(spark_sql "SELECT count(*) - count(DISTINCT topic, partition, offset), max(offset) - min(offset) + 1 - count(DISTINCT offset) FROM bronze_trades WHERE date = current_date() AND partition = 0")"
result "bronze raw.trades p0 today: duplicates|gaps" "${gaps:-query failed}"
print_results "HDFS NameNode pod down"
