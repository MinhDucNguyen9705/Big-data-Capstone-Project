#!/usr/bin/env bash
# Re-run the nightly jobs that failed during the 2026-12-23 disk-full incident, one at a time (schedule arguments).
set -uo pipefail
cd ~/Big-data-Capstone-Project; export PROFILE=local-ha; K="kubectl --context kind-crypto -n spark"
busy() { $K get sparkapplications --no-headers -o custom-columns=N:.metadata.name,S:.status.applicationState.state | awk '$1 !~ /^stream-/ && $2 ~ /RUNNING|SUBMITTED|PENDING/' | grep -q .; }
sleep 420   # let the 01:50 batch-graph start
for job in batch-gold batch-stats batch-ml; do
  while busy; do sleep 30; done
  echo "$(date -u +%FT%TZ) start $job"
  make batch-run JOB=$job WAIT=1 2>&1 | tail -3
  echo "$(date -u +%FT%TZ) end $job"
done
echo RERUN_DONE
