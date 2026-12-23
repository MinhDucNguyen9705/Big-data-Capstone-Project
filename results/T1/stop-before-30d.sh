#!/usr/bin/env bash
until grep -q "ds-7d state=" ~/results/T1/data-scaling/results.txt 2>/dev/null; do sleep 5; done
pkill -f vh-and-data.sh; sleep 2; pkill -f "fixed-run.sh ds-30d"
kubectl --context kind-crypto -n spark delete sparkapplication ds-30d --ignore-not-found --wait=true
echo "stopped before ds-30d at $(date -u +%FT%TZ)" | tee -a ~/results/T1/ops.log
