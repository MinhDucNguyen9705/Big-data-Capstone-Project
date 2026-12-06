#!/usr/bin/env bash
# One-off run of a scheduled batch job (A4): copy a ScheduledSparkApplication's spec.template into a new
# SparkApplication `<job>-run-<MMDDHHMMSS>` and submit it. For manual reruns and backfills; the schedule itself is
# untouched. Owner: A (Platform).
# Usage: JOB=<name> [ARGS="--date 2025-09-01"] [WAIT=1] deploy/scripts/batch-run.sh      (or: make batch-run JOB=...)
#   JOB   ScheduledSparkApplication in namespace spark, or deploy/spark/<JOB>.yaml when it is not deployed
#   ARGS  replaces spec.arguments (space-separated; quote the whole value)
#   WAIT  1 = wait for COMPLETED/FAILED (timeout TIMEOUT s, default 3600) and print the driver log tail
set -euo pipefail
. "$(dirname "$0")/lib.sh"
require_tools kubectl jq

JOB="${JOB:-}"
[[ -n "$JOB" ]] || die "usage: make batch-run JOB=<scheduledsparkapplication name> [ARGS=\"...\"] [WAIT=1]"

if k -n spark get scheduledsparkapplication "$JOB" >/dev/null 2>&1; then
  src="$(k -n spark get scheduledsparkapplication "$JOB" -o json)"
  from="cluster"
elif [[ -f "$DEPLOY_DIR/spark/$JOB.yaml" ]]; then
  src="$(k apply --dry-run=client -o json -f "$DEPLOY_DIR/spark/$JOB.yaml")"
  from="deploy/spark/$JOB.yaml"
else
  die "no ScheduledSparkApplication '$JOB' in namespace spark and no deploy/spark/$JOB.yaml"
fi
[[ "$(jq -r .kind <<<"$src")" == ScheduledSparkApplication ]] || die "$JOB is not a ScheduledSparkApplication"

# Pod names derive from the app name (<name>-driver, executor prefixes): keep it short and DNS-safe.
name="$(printf '%s-run-%s' "${JOB:0:40}" "$(date -u +%m%d%H%M%S)" | tr '[:upper:]_' '[:lower:]-')"
args_json="null"
if [[ -n "${ARGS:-}" ]]; then
  read -r -a argv <<<"$ARGS"
  args_json="$(printf '%s\n' "${argv[@]}" | jq -R . | jq -s .)"
fi

jq --arg name "$name" --arg job "$JOB" --argjson args "$args_json" '{
    apiVersion: .apiVersion,
    kind: "SparkApplication",
    metadata: {
      name: $name,
      namespace: "spark",
      labels: ((.metadata.labels // {}) + {"cryptopipe.io/batch-run": $job})
    },
    spec: (.spec.template + (if $args == null then {} else {arguments: $args} end))
  }' <<<"$src" | k apply -f - >/dev/null
ok "submitted SparkApplication $name (template from $from, arguments: $(k -n spark get sparkapplication "$name" -o jsonpath='{.spec.arguments}'))"

[[ "${WAIT:-0}" == 1 ]] || { log "follow: kubectl -n spark get sparkapplication $name -w"; exit 0; }
start=$(date +%s); state=""
while (( $(date +%s) - start < ${TIMEOUT:-3600} )); do
  state="$(k -n spark get sparkapplication "$name" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)"
  case "$state" in COMPLETED|FAILED|SUBMISSION_FAILED) break ;; esac
  sleep 10
done
driver="$(k -n spark get sparkapplication "$name" -o jsonpath='{.status.driverInfo.podName}' 2>/dev/null || true)"
# The job's own output (prints, JSON log lines, tracebacks), without Spark's "yy/mm/dd hh:mm:ss LEVEL" lines.
[[ -n "$driver" ]] && k -n spark logs "$driver" --tail=2000 2>/dev/null \
  | grep -vE '^[0-9]{2}/[0-9]{2}/[0-9]{2} [0-9:]{8} (INFO|WARN|DEBUG)|^\s+at ' | tail -15 || true
[[ "$state" == COMPLETED ]] || die "$name ended in state '${state:-unknown}' after $(( $(date +%s) - start ))s"
ok "$name COMPLETED in $(( $(date +%s) - start ))s"
