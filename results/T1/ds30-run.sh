#!/usr/bin/env bash
# 30-day data-scaling run with batch-silver suspended (its DA run would add ~8 GB next to 4 x 2.4 GB executors).
K="kubectl --context kind-crypto -n spark"
$K patch scheduledsparkapplication batch-silver --type merge -p '{"spec":{"suspend":true}}' >/dev/null
echo "suspended batch-silver for ds-30d $(date -u +%FT%TZ)" >> ~/results/T1/ops.log
trap '$K patch scheduledsparkapplication batch-silver --type merge -p "{\"spec\":{\"suspend\":false}}" >/dev/null; echo "resumed batch-silver after ds-30d $(date -u +%FT%TZ)" >> ~/results/T1/ops.log' EXIT
~/results/T1/ds-paused.sh 30
