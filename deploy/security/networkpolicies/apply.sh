#!/usr/bin/env bash
# Apply (or with --delete remove) the NetworkPolicies (owner A, A5): baseline.yaml (default deny, DNS, node traffic)
# in every application namespace, then flows.yaml (the allowed flows). Run by deploy-all.sh with SECURE=1.
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
require_tools kubectl
DIR="$DEPLOY_DIR/security/networkpolicies"
NAMESPACES=(ingest kafka spark storage serving monitoring)

if [[ "${1:-}" == --delete ]]; then
  k delete -f "$DIR/flows.yaml" --ignore-not-found >/dev/null
  for ns in "${NAMESPACES[@]}"; do sed "s/NAMESPACE/$ns/" "$DIR/baseline.yaml" | k delete -f - --ignore-not-found >/dev/null; done
  ok "NetworkPolicies removed"
  exit 0
fi
# Flows first, then the default deny: no window in which a namespace is closed without its allow rules.
k apply -f "$DIR/flows.yaml" >/dev/null
for ns in "${NAMESPACES[@]}"; do
  k get namespace "$ns" >/dev/null 2>&1 || continue
  sed "s/NAMESPACE/$ns/" "$DIR/baseline.yaml" | k apply -f - >/dev/null
done
ok "NetworkPolicies applied: default deny + allowed flows in ${NAMESPACES[*]} ($(k get networkpolicy -A --no-headers | wc -l | tr -d ' ') policies)"
