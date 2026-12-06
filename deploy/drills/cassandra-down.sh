#!/usr/bin/env bash
# Drill: Cassandra node down (owner A with E, A6). The checkpoint Cassandra is one node, so this is a full outage of
# the serving store: every stream-ohlcv write fails until it is back.
#   measure: CQL downtime, stream-ohlcv errors and restarts, time until new candles are written, nodetool status
# Usage: bash deploy/drills/cassandra-down.sh
. "$(dirname "$0")/lib-drill.sh"

cql_up() { cql 'SELECT release_version FROM system.local;' >/dev/null 2>&1; }
# newest candle write (writetime, µs) in today's BTC-USDT partition (newest windows first: clustering DESC)
latest_write() {
  cql "SELECT writetime(close) FROM crypto.ohlcv_1m WHERE symbol='BTC-USDT' AND day='$(date -u +%F)' LIMIT 4;" 2>/dev/null \
    | grep -oE '^ *[0-9]{13,}' | sort -n | tail -1 | tr -d ' '
}
w0="$(latest_write)"
candles_moved() { local w; w="$(latest_write)"; [[ "$w" =~ ^[0-9]+$ && "$w" != "$w0" ]]; }
before="$(app_state stream-ohlcv)"
say "before: stream-ohlcv $before, latest candle write_ts $w0, nodes: $(k -n storage exec cassandra-0 -c cassandra -- nodetool status 2>/dev/null | grep -cE '^UN') UN"

fault "kubectl delete pod cassandra-0"
k -n storage delete pod cassandra-0 --wait=false >/dev/null
sleep 10
err0="$(k -n spark logs stream-ohlcv-driver --since=2m 2>/dev/null | grep -ciE 'NoNodeAvailable|AllNodesFailed|Cassandra.*(error|exception)')"
say "stream-ohlcv during the outage: $(app_state stream-ohlcv), Cassandra errors in the driver log so far: $err0"
wait_until 900 "CQL answers again" cql_up
result "Cassandra down (CQL unavailable)" "$(elapsed) s"
say "nodetool status: $(k -n storage exec cassandra-0 -c cassandra -- nodetool status 2>/dev/null | grep -E '^[UD][NLJM]' | awk '{print $1, $2}' | tr '\n' ' ')"
wait_until 900 "stream-ohlcv wrote new candles" candles_moved
result "candles written again" "$(elapsed) s"
errs="$(k -n spark logs stream-ohlcv-driver --since=20m 2>/dev/null | grep -ciE 'NoNodeAvailable|AllNodesFailed|Cassandra.*(error|exception)')"
result "Cassandra errors in stream-ohlcv driver log" "$errs lines (current driver)"
result "stream-ohlcv before / after" "$before / $(app_state stream-ohlcv)"
print_results "Cassandra node down (single node)"
