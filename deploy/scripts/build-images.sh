#!/usr/bin/env bash
# Build cryptopipe-spark, -ingest, -hive (A3), -serving (E3), -airflow, -api and -web, tag them <git short sha> and latest, load them into kind
# (PROFILE=k3s: into the K3s server and agents, T7).
# Owner: A (Platform). Usage: deploy/scripts/build-images.sh [--no-load]
set -euo pipefail
. "$(dirname "$0")/lib.sh"

require_tools docker git
LOAD=1
[[ "${1:-}" == "--no-load" ]] && LOAD=0

cd "$REPO_ROOT"
TAG="$(git rev-parse --short HEAD)"
# Uncommitted or untracked changes in what goes into the images -> "<sha>-dirty", so two different builds never
# share a tag (`git diff` alone ignores new, untracked files).
[[ -z "$(git status --porcelain -- src docker conf pyproject.toml web deploy/serving deploy/airflow/dags deploy/spark/backfill tests/fixtures/gold)" ]] || TAG="${TAG}-dirty"

images=()
for name in spark ingest hive serving airflow api web; do
  log "building cryptopipe-$name:$TAG"
  start=$(date +%s)
  dockerfile="docker/$name/Dockerfile"
  [[ "$name" == serving ]] && dockerfile="deploy/serving/Dockerfile"  # E3 keeps its UI image next to its manifests
  extra_tags=()
  # The streaming manifests (stream-*.yaml, speed/stream-*.yaml) run cryptopipe-spark:dev
  [[ "$name" == spark ]] && extra_tags=(-t "cryptopipe-spark:dev")
  docker build -f "$dockerfile" -t "cryptopipe-$name:$TAG" -t "cryptopipe-$name:latest" "${extra_tags[@]}" .
  ok "cryptopipe-$name:$TAG built in $(( $(date +%s) - start )) s, size $(docker image inspect -f '{{.Size}}' "cryptopipe-$name:$TAG" | awk '{printf "%.0f MB", $1/1e6}')"
  images+=("cryptopipe-$name:$TAG" "cryptopipe-$name:latest")
  [[ "$name" == spark ]] && images+=("cryptopipe-spark:dev")
done

if ((LOAD)); then
  if k3s_profile; then
    k3s_load "${images[@]}"
  elif [[ "$PROFILE" == cloud ]]; then
    warn "PROFILE=cloud: push the images to the registry instead of kind load (Q2)"
  elif cluster_exists; then
    kind_load "${images[@]}"
  else
    warn "kind cluster '$CLUSTER_NAME' does not exist; images built but not loaded (run make cluster-up)"
  fi
fi
