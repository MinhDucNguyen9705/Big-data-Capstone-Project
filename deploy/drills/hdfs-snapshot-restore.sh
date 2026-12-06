#!/usr/bin/env bash
# Drill: HDFS snapshot + restore of /lake/silver (owner A, A6).
#   allowSnapshot /lake/silver, createSnapshot, delete one partition (default: the oldest date of silver/klines),
#   restore it from .snapshot, compare file count, bytes and rows before and after.
# Usage: [TABLE=klines|trades] [DATE=<yyyy-mm-dd>] bash deploy/drills/hdfs-snapshot-restore.sh
. "$(dirname "$0")/lib-drill.sh"
TABLE="${TABLE:-klines}" ROOT=/lake/silver
DATE="${DATE:-$(hdfs_admin dfs -ls -C "$ROOT/$TABLE" 2>/dev/null | grep -oE 'date=[0-9-]+' | sort | head -1 | cut -d= -f2)}"
[[ -n "$DATE" ]] || die "no date partition in $ROOT/$TABLE"
PART="$ROOT/$TABLE/date=$DATE" SNAP="drill-$(date -u +%Y%m%d%H%M%S)"
counts() { hdfs_admin dfs -count "$PART" 2>/dev/null | awk '{print "files=" $2 " bytes=" $3}'; }
rows() { spark_sql "SELECT count(*) FROM silver_$TABLE WHERE date = DATE'$DATE'"; }

hdfs_admin dfsadmin -allowSnapshot "$ROOT" >/dev/null
before="$(counts)"; rows_before="$(rows)"
say "partition $PART: $before rows=$rows_before"
hdfs_admin dfs -createSnapshot "$ROOT" "$SNAP" >/dev/null || die "createSnapshot failed"
say "snapshot $ROOT/.snapshot/$SNAP created"

fault "delete $PART (skipTrash)"
hdfs_admin dfs -rm -r -skipTrash "$PART" >/dev/null
say "after delete: $(hdfs_admin dfs -test -e "$PART" 2>/dev/null && echo present || echo gone)"
hdfs_admin dfs -cp -p "$ROOT/.snapshot/$SNAP/$TABLE/date=$DATE" "$ROOT/$TABLE/" || die "restore failed"
result "restore time (cp -p from .snapshot)" "$(elapsed) s"
after="$(counts)"; rows_after="$(rows)"
result "partition before" "$before rows=$rows_before"
result "partition after" "$after rows=$rows_after"
[[ "$before" == "$after" && "$rows_before" == "$rows_after" ]] && result "match" "yes" || result "match" "NO"
hdfs_admin dfs -deleteSnapshot "$ROOT" "$SNAP" >/dev/null && say "snapshot $SNAP deleted (the folder stays snapshottable)"
print_results "HDFS snapshot + restore ($PART)"
