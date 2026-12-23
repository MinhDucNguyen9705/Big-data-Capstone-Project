#!/usr/bin/env bash
# T6 clean cluster: crypto-t6 (scratch disk), PROFILE=local-ha, every flag + SECURE=1, from ~/wt-int (main + T1..T6).
set -uo pipefail
export CLUSTER_NAME=crypto-t6 PROFILE=local-ha
cd ~/wt-int
. deploy/scripts/lib.sh
step() { echo "=== $(date -u +%FT%TZ) $*"; }
t0=$(date +%s)
step "preload host images (ghcr operator is slow from GCP)"
kind_load $(docker images --format '{{.Repository}}:{{.Tag}}' | grep -vE '^cryptopipe|kindest|hello-world|<none>|^ubuntu')
step "make cluster-up"; make cluster-up || { echo "FAIL cluster-up"; exit 1; }
step "make build-images"; make build-images || { echo "FAIL build-images"; exit 1; }
step "make deploy WITH_JOBS=1 WITH_SERVING=1 WITH_LOGGING=1 WITH_SCALING=1 SECURE=1"
make deploy WITH_JOBS=1 WITH_SERVING=1 WITH_LOGGING=1 WITH_SCALING=1 SECURE=1 || { echo "FAIL deploy rc=$?"; exit 1; }
step "BRINGUP_OK total $(( $(date +%s)-t0 )) s"
