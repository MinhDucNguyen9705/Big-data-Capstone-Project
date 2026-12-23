#!/usr/bin/env bash
# Re-run of bringup.sh's deploy step: the worktree has no .venv, so python_bin fell back to system python3 (no
# pyspark) and gen_topics.py --check failed at import. The venv on PATH fixes it; nothing else changed.
set -uo pipefail
export CLUSTER_NAME=crypto-t6 PROFILE=local-ha PATH=~/Big-data-Capstone-Project/.venv/bin:$PATH
cd ~/wt-int; t0=$(date +%s)
echo "=== $(date -u +%FT%TZ) make deploy WITH_JOBS=1 WITH_SERVING=1 WITH_LOGGING=1 WITH_SCALING=1 SECURE=1 (attempt 5: T6 709ef85, leftover E policies of attempt 3 removed)"
make deploy WITH_JOBS=1 WITH_SERVING=1 WITH_LOGGING=1 WITH_SCALING=1 SECURE=1 || { echo "FAIL deploy rc=$?"; exit 1; }
echo "=== $(date -u +%FT%TZ) BRINGUP_OK deploy $(( $(date +%s)-t0 )) s"
