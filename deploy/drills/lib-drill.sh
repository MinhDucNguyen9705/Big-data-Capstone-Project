#!/usr/bin/env bash
# Shared helpers for the failure drills (owner A, A6). Sourced by deploy/drills/<drill>.sh.
# Every drill prints timestamped lines (UTC, seconds since the fault = T+) and ends with a RESULT block that goes
# into the notes. Drills are meant for PROFILE=local-ha on the VM (3 brokers RF 3, 3 DataNodes replication 3).
set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/../scripts/lib.sh"
require_tools kubectl jq

T0=""
now() { date -u +%s.%N | cut -c1-14; }
fault() { T0="$(now)"; say "FAULT: $*"; }
elapsed() { [[ -n "$T0" ]] && awk -v a="$T0" -v b="$(now)" 'BEGIN {printf "%.1f", b - a}' || echo "-"; }
say() { printf '%s T+%-7s %s\n' "$(date -u +%H:%M:%S)" "$(elapsed)" "$*"; }
RESULTS=()
result() { RESULTS+=("$(printf '%-34s %s' "$1" "$2")"); say "RESULT $1: $2"; }
print_results() {
  echo; echo "== RESULT ($1, $(date -u +%F))"
  printf '  %s\n' "${RESULTS[@]}"
}

# wait_until <timeout s> <description> <command...>: poll every 2 s; prints and returns the seconds since FAULT.
wait_until() {
  local timeout=$1 what=$2 start; shift 2
  start=$(date +%s)
  until "$@" >/dev/null 2>&1; do
    (( $(date +%s) - start > timeout )) && { say "TIMEOUT after ${timeout}s waiting for: $what"; return 1; }
    sleep 2
  done
  say "$what"
}

pod_ready() { [[ "$(k -n "$1" get pod "$2" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)" == True ]]; }

# hdfs_admin <hdfs args...>: run as the HDFS superuser in the NameNode pod
hdfs_admin() { k -n storage exec hdfs-namenode-0 -c namenode -- env HADOOP_ROOT_LOGGER=WARN,console hdfs "$@"; }

# app_state <sparkapplication>: "<state> attempts=<n>"
app_state() {
  k -n spark get sparkapplication "$1" -o jsonpath='{.status.applicationState.state} attempts={.status.submissionAttempts}' 2>/dev/null
}

# last_batch <sparkapplication> <query>: last streaming_batch id the driver logged for that query in the last 15 min
# (stream_* jobs; query names are <job>_<topic with . -> _>, e.g. stream_bronze_raw_trades, stream_ohlcv_candles).
# --since, not --tail: Spark logs ~80 lines of progress JSON per query and batch.
last_batch() {
  k -n spark logs "$1-driver" --since=15m 2>/dev/null | grep '"msg": "streaming_batch"' | grep "\"query\": \"$2\"" \
    | tail -1 | jq -r '.batch_id' 2>/dev/null
}

# spark_sql "<SQL>": run one Spark SQL query on the lake in a throwaway pod (cryptopipe-spark image, local mode).
# Views: bronze_trades, silver_klines, silver_trades = /lake/<layer>/<table> (read-only queries).
spark_sql() {
  local py
  py="$(cat <<EOF
from pyspark.sql import SparkSession
s = SparkSession.builder.master("local[2]").getOrCreate(); s.sparkContext.setLogLevel("ERROR")
base = "hdfs://hdfs-namenode.storage:8020/lake"
for view, path in (("bronze_trades", "bronze/trades"), ("silver_klines", "silver/klines"), ("silver_trades", "silver/trades")):
    try: s.read.parquet(f"{base}/{path}").createOrReplaceTempView(view)
    except Exception: pass
for row in s.sql("""$1""").collect(): print("|".join(str(v) for v in row))
EOF
)"
  printf '%s\n' "$py" | k -n spark run "drill-sql-$RANDOM" --rm -i --quiet --restart=Never \
    --image=cryptopipe-spark:latest --image-pull-policy=Never --env HADOOP_USER_NAME=spark \
    --command -- bash -c 'cat > /tmp/q.py && /opt/spark/bin/spark-submit /tmp/q.py 2>/dev/null' \
    | grep -vE '^(All commands and output|If you don.t see a command prompt)'
}
