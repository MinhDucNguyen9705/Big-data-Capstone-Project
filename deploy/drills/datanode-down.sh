#!/usr/bin/env bash
# Drill: one HDFS DataNode down (owner A, A6). PROFILE=local-ha (3 DataNodes, dfs.replication 3).
#   default: delete pod hdfs-datanode-<N> (the StatefulSet recreates it) -> time until it is back in the cluster;
#            the NameNode only declares a DataNode dead after 10.5 min, so a quick restart re-replicates nothing
#   HOLD=<s>: keep it down for <s> s (scale the StatefulSet to N), long enough to be declared dead, then bring it back
#   measure: live DataNodes, under-replicated blocks over time, time until the under-replicated count is back to its
#   pre-fault level (0 on a settled cluster; a setrep backlog may still be draining), stream app states
# Usage: [N=2] [HOLD=0] bash deploy/drills/datanode-down.sh
. "$(dirname "$0")/lib-drill.sh"
N="${N:-2}" HOLD="${HOLD:-0}"
replicas="$(k -n storage get statefulset hdfs-datanode -o jsonpath='{.spec.replicas}')"
(( replicas >= 3 )) || die "needs 3 DataNodes (PROFILE=local-ha); found $replicas"
POD="hdfs-datanode-$N"

live() { hdfs_admin dfsadmin -report -live 2>/dev/null | awk -F'[()]' '/^Live datanodes/ {print $2}'; }
under() { hdfs_admin dfsadmin -report 2>/dev/null | awk -F': ' '/Under replicated blocks/ {print $2; exit}'; }
streams() { echo "bronze=$(app_state stream-bronze) ohlcv=$(app_state stream-ohlcv)"; }
all_live() { [[ "$(live)" == "$replicas" ]]; }
u0=""  # under-replicated blocks before the fault
uid0="$(k -n storage get pod "$POD" -o jsonpath='{.metadata.uid}')"
# a new pod (not the old one, still Ready while it terminates) is Ready
replaced_and_ready() { [[ "$(k -n storage get pod "$POD" -o jsonpath='{.metadata.uid}' 2>/dev/null)" != "$uid0" ]] && pod_ready storage "$POD"; }
back_to_baseline() { local u; u="$(under)"; [[ "$u" =~ ^[0-9]+$ ]] && (( u <= u0 )); }

u0="$(under)"
say "before: live DataNodes $(live), under-replicated blocks $u0, $(streams)"
before_streams="$(streams)"
if (( HOLD > 0 )); then
  fault "scale hdfs-datanode $replicas -> $N (removes $POD) for ${HOLD}s"
  k -n storage scale statefulset hdfs-datanode --replicas="$N" >/dev/null
  end=$(( $(date +%s) + HOLD )); peak=0
  while (( $(date +%s) < end )); do
    u="$(under)"; (( ${u:-0} > peak )) && peak=$u
    say "live $(live), under-replicated blocks $u"
    sleep 30
  done
  result "under-replicated blocks (peak while down)" "$peak"
  say "bring $POD back"
  k -n storage scale statefulset hdfs-datanode --replicas="$replicas" >/dev/null
else
  fault "kubectl delete pod $POD"
  k -n storage delete pod "$POD" --wait=false >/dev/null
fi
wait_until 600 "new $POD Ready" replaced_and_ready
result "new DataNode pod Ready" "$(elapsed) s"
# Live count alone says nothing after a quick restart (the NameNode keeps a silent DataNode "live" for 10.5 min):
# the new DataNode is back once it has sent its first full block report.
block_report_sent() { k -n storage logs "$POD" -c datanode 2>/dev/null | grep 'Successfully sent block report' >/dev/null; }  # not grep -q: SIGPIPE + pipefail
wait_until 600 "new $POD sent its first block report" block_report_sent
wait_until 600 "all $replicas DataNodes live in the NameNode report" all_live
result "DataNode back in the cluster (block report)" "$(elapsed) s"
wait_until 1800 "under-replicated blocks back to the pre-fault level ($u0)" back_to_baseline
result "replication back to pre-fault level ($u0)" "$(elapsed) s"
result "stream apps before / after" "$before_streams / $(streams)"
print_results "HDFS DataNode down (HOLD=${HOLD}s)"
