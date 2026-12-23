#!/usr/bin/env bash
# Kill ds-* runs if host MemAvailable < 2 GiB (the VM froze at 12:59 with no swap). Logs every minute.
while pgrep -f "ds-paused.sh|ds30-retry.sh" >/dev/null; do
  a=$(awk '/MemAvailable/{print int($2/1024)}' /proc/meminfo)
  echo "$(date -u +%T) avail_mib=$a" >> ~/results/T1/mem-guard.log
  if (( a < 2048 )); then
    echo "$(date -u +%FT%TZ) mem-guard: avail ${a} MiB < 2048, deleting ds-* apps" | tee -a ~/results/T1/ops.log
    kubectl --context kind-crypto -n spark get sparkapplication -o name | grep '/ds-' | xargs -r kubectl --context kind-crypto -n spark delete
  fi
  sleep 20
done
