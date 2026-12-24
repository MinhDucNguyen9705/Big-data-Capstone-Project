#!/usr/bin/env bash
# Every 15 s: one line per running executor: time app node cpu mem (label sparkoperator.k8s.io/app-name). T7.
K="kubectl --context k3s-crypto -n spark"
while :; do
  t=$(date -u +%T)
  top=$($K top pods -l spark-role=executor --no-headers 2>/dev/null)
  $K get pods -l spark-role=executor --field-selector=status.phase=Running --no-headers \
    -o custom-columns=P:.metadata.name,A:.metadata.labels.sparkoperator\\.k8s\\.io/app-name,N:.spec.nodeName 2>/dev/null \
  | while read -r p a n; do echo "$t $a $n $p $(awk -v p="$p" '$1==p{print $2, $3}' <<<"$top")"; done
  sleep 15
done
