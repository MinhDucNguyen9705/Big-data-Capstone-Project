#!/usr/bin/env bash
# Delete t2-perf if host MemAvailable < 2 GiB (no swap on the VM).
while pgrep -f run-t2.sh >/dev/null; do
  a=$(awk '/MemAvailable/{print int($2/1024)}' /proc/meminfo); echo "$(date -u +%T) avail_mib=$a" >> ~/results/T2/mem-guard.log
  if (( a < 2048 )); then echo "$(date -u +%FT%TZ) mem-guard: deleting t2-perf (avail $a MiB)" | tee -a ~/results/T1/ops.log
    kubectl --context kind-crypto -n spark delete sparkapplication t2-perf --ignore-not-found; fi
  sleep 20; done
