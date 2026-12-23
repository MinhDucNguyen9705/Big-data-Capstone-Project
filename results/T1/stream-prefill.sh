#!/usr/bin/env bash
set -uo pipefail
cd ~/Big-data-Capstone-Project
for e in 1 2 4; do
  echo "=== executors=$e $(date -u +%T)"
  EXECUTORS=$e PARTITIONS="6 12" SPEEDS="0" MINUTES=180 PREFILL=1 OUT=~/results/T1/stream-prefill/e$e PROFILE=local-ha \
    bash deploy/scaling/stream-load.sh || echo "FAILED executors=$e"
done
echo PREFILL_DONE
