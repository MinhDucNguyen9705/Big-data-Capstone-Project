#!/usr/bin/env bash
# Undo deploy/k3s/up.sh (T7). Owner: A (Platform). Run ON crypto-vm: `make k3s-down`.
#   default        stop the agent VMs (no CPU cost while stopped; their disks and the cluster state are kept)
#   STOP_SERVER=1  also stop the k3s server on this host (systemctl stop k3s + k3s-killall.sh): frees its memory
#   DELETE_AGENTS=1  delete the agent VMs and their disks (asks first; YES=1 to skip)
#   UNINSTALL=1    uninstall k3s from this host and remove the kubectl context (asks first; YES=1 to skip)
# Never touches the kind cluster. Bring it back afterwards with
#   docker start crypto-control-plane crypto-worker crypto-worker2 && make vm-start
set -euo pipefail
export PROFILE=k3s   # these scripts only ever manage the K3s cluster (context k3s-crypto), whatever the shell has
. "$(dirname "$0")/../scripts/lib.sh"

require_tools gcloud
ZONE="${ZONE:-asia-southeast1-b}"
PROJECT="${PROJECT:-$(gcloud config get-value project 2>/dev/null)}"
K3S_AGENTS="${K3S_AGENTS:-crypto-k3s-2 crypto-k3s-3}"
CTX="${KUBE_CONTEXT:-$KCTX}"
DATA_DIR="${DATA_DIR:-${SCRATCH_MNT:-/mnt/scratch}/k3s}"   # must match up.sh: k3s-killall.sh only finds shims under it
[[ "${YES:-0}" == 1 ]] && ASSUME_YES=1

# shellcheck disable=SC2086
if [[ "${DELETE_AGENTS:-0}" == 1 ]]; then
  confirm "delete the VMs $K3S_AGENTS and their disks in $PROJECT/$ZONE?" || die "not deleted"
  gcloud compute instances delete $K3S_AGENTS --zone "$ZONE" --project "$PROJECT" --quiet
  ok "deleted $K3S_AGENTS"
else
  gcloud compute instances stop $K3S_AGENTS --zone "$ZONE" --project "$PROJECT" --quiet >/dev/null
  ok "stopped $K3S_AGENTS (start them again with make k3s-up)"
fi

if [[ "${UNINSTALL:-0}" == 1 ]]; then
  confirm "uninstall k3s from $(hostname) (its data dir and volumes are removed)?" || die "not uninstalled"
  sudo K3S_DATA_DIR="$DATA_DIR" /usr/local/bin/k3s-uninstall.sh >/dev/null
  kubectl config delete-context "$CTX" >/dev/null 2>&1 || true
  kubectl config delete-cluster "$CTX" >/dev/null 2>&1 || true
  kubectl config delete-user "$CTX" >/dev/null 2>&1 || true
  ok "k3s uninstalled, context $CTX removed"
elif [[ "${STOP_SERVER:-0}" == 1 ]]; then
  sudo systemctl stop k3s
  # The installed killall/uninstall scripts default to /var/lib/rancher/k3s; without K3S_DATA_DIR they leave every pod
  # of a --data-dir install running (seen on 2026-12-25: 35 shims, ~12 GB, still up after "stopped").
  sudo K3S_DATA_DIR="$DATA_DIR" /usr/local/bin/k3s-killall.sh >/dev/null 2>&1 || true
  left="$(pgrep -fc "$DATA_DIR/data/.*/containerd-shim" || true)"
  [[ "${left:-0}" == 0 ]] || die "k3s stopped but $left containerd-shim processes are still running under $DATA_DIR"
  ok "k3s server stopped (sudo systemctl start k3s to resume)"
fi
