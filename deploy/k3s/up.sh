#!/usr/bin/env bash
# PROFILE=k3s (T7): a 3-host K3s cluster. Owner: A (Platform). Run ON crypto-vm: `make k3s-up`.
#   server: this host (crypto-vm, e2-standard-8), K3s data on the scratch disk (DATA_DIR) instead of the root disk
#   agents: K3S_AGENTS (default crypto-k3s-2 crypto-k3s-3), e2-standard-2, created here with gcloud if missing
# Then the usual steps with the profile: PROFILE=k3s make cluster-up build-images deploy smoke (deploy/README.md).
# Idempotent: every step is skipped when already done. Undo with deploy/k3s/down.sh (make k3s-down).
#
# Before: stop the kind cluster's node containers (docker stop crypto-control-plane crypto-worker crypto-worker2):
# both clusters would fit next to each other port-wise, but not in 32 GB. The kind cluster and its data are kept.
# Needs: sudo, gcloud logged in with rights to create instances in PROJECT, and CPU quota for the agents.
# The agents take the free part of the trial quota (CPUs all regions 12 = 8 for crypto-vm + 2 x 2).
# The firewall rule default-allow-internal (10.128.0.0/9) already lets the nodes talk; nothing is opened publicly.
set -euo pipefail
export PROFILE=k3s   # these scripts only ever manage the K3s cluster (context k3s-crypto), whatever the shell has
. "$(dirname "$0")/../scripts/lib.sh"

require_tools kubectl gcloud curl
K3S_VERSION="${K3S_VERSION:-v1.37.4+k3s1}"          # same Kubernetes minor as the kind node image (1.37)
ZONE="${ZONE:-asia-southeast1-b}"
PROJECT="${PROJECT:-$(gcloud config get-value project 2>/dev/null)}"
K3S_AGENTS="${K3S_AGENTS:-crypto-k3s-2 crypto-k3s-3}"
AGENT_TYPE="${AGENT_TYPE:-e2-standard-2}"
AGENT_DISK_GB="${AGENT_DISK_GB:-50}"                 # pd-standard: the SSD quota has 50 GB left
SCRATCH_LABEL="${SCRATCH_LABEL:-scratch}"            # the T6 scratch disk (crypto-vm-scratch, 250 GB pd-standard)
SCRATCH_MNT="${SCRATCH_MNT:-/mnt/scratch}"
DATA_DIR="${DATA_DIR:-$SCRATCH_MNT/k3s}"
CTX="${KUBE_CONTEXT:-$KCTX}"
SERVER_NAME="$(hostname -s)"   # node name crypto-vm (hostname is the GCE FQDN)
SERVER_IP="${K3S_SERVER_IP:-$(hostname -I | awk '{print $1}')}"
[[ -n "$PROJECT" ]] || die "no gcloud project: set PROJECT=<id> or gcloud config set project <id>"

if command -v docker >/dev/null && docker ps --format '{{.Names}}' | grep -q '^crypto-control-plane$'; then
  warn "the kind cluster is running: stop it first for the memory (docker stop crypto-control-plane crypto-worker crypto-worker2)"
  [[ "${ALLOW_KIND:-0}" == 1 ]] || die "refusing while kind runs (ALLOW_KIND=1 to go on anyway)"
fi

# 1. Scratch disk for the K3s data dir (local-path volumes, images). Mounted for this boot only, not in fstab.
if ! mountpoint -q "$SCRATCH_MNT"; then
  dev="/dev/disk/by-label/$SCRATCH_LABEL"
  [[ -e "$dev" ]] || die "no disk labelled $SCRATCH_LABEL (set DATA_DIR to a directory with enough space)"
  sudo mkdir -p "$SCRATCH_MNT" && sudo mount "$dev" "$SCRATCH_MNT"
fi
ok "data dir $DATA_DIR ($(df -h --output=avail "$SCRATCH_MNT" | tail -1 | tr -d ' ') free)"

# 2. K3s server on this host. traefik/servicelb off: nothing binds 80/443, Services stay ClusterIP/NodePort.
#    Autostart is off: after a reboot the scratch disk is not mounted, and k3s would start an empty cluster on the
#    root disk. `make k3s-up` mounts it and starts k3s again.
#    The kubelet root dir (emptyDir volumes, pod sandboxes) goes on the scratch disk too: with it on a nearly full root
#    disk the node reports DiskPressure (nodefs.available < 10 %) and nothing schedules (/etc/rancher/k3s/config.yaml).
if ! sudo grep -qs "root-dir=$DATA_DIR/kubelet" /etc/rancher/k3s/config.yaml; then
  sudo mkdir -p /etc/rancher/k3s "$DATA_DIR/kubelet"
  printf 'kubelet-arg:\n  - "root-dir=%s/kubelet"\n' "$DATA_DIR" | sudo tee /etc/rancher/k3s/config.yaml >/dev/null
  if systemctl is-active --quiet k3s; then sudo systemctl restart k3s; fi
fi
if systemctl is-active --quiet k3s; then
  ok "k3s server already running ($(sudo k3s --version | head -1 | awk '{print $3}'))"
elif systemctl cat k3s >/dev/null 2>&1; then
  log "starting the installed k3s server"
  sudo systemctl start k3s
else
  log "installing k3s $K3S_VERSION server on $SERVER_NAME ($SERVER_IP)"
  curl -sfL https://get.k3s.io | sudo INSTALL_K3S_VERSION="$K3S_VERSION" sh -s - server \
    --data-dir "$DATA_DIR" --node-name "$SERVER_NAME" --node-ip "$SERVER_IP" \
    --disable traefik --disable servicelb --write-kubeconfig-mode 600 >/dev/null
  sudo systemctl disable k3s >/dev/null 2>&1
fi
until sudo k3s kubectl get node "$SERVER_NAME" >/dev/null 2>&1; do sleep 3; done

# 3. kubeconfig: merge as context $CTX next to kind-crypto (cluster/user renamed so nothing clashes).
mkdir -p ~/.kube
tmp="$(mktemp)"
sudo cat /etc/rancher/k3s/k3s.yaml | sed -e "s/: default$/: $CTX/" -e "s/name: default$/name: $CTX/" >"$tmp"
KUBECONFIG="$HOME/.kube/config:$tmp" kubectl config view --flatten >"$tmp.merged"
install -m 600 "$tmp.merged" ~/.kube/config
rm -f "$tmp" "$tmp.merged"
ok "kubectl context $CTX"

# 4. Agent VMs: create if missing, start if stopped.
for agent in $K3S_AGENTS; do
  status="$(gcloud compute instances describe "$agent" --zone "$ZONE" --project "$PROJECT" --format='value(status)' 2>/dev/null || true)"
  if [[ -z "$status" ]]; then
    log "creating $agent ($AGENT_TYPE, ${AGENT_DISK_GB} GB pd-standard, $ZONE)"
    gcloud compute instances create "$agent" --zone "$ZONE" --project "$PROJECT" --machine-type "$AGENT_TYPE" \
      --image-family ubuntu-2404-lts-amd64 --image-project ubuntu-os-cloud \
      --boot-disk-size "${AGENT_DISK_GB}GB" --boot-disk-type pd-standard \
      --labels app=cryptopipe,role=k3s-agent --quiet >/dev/null
  elif [[ "$status" != RUNNING ]]; then
    log "starting $agent ($status)"
    gcloud compute instances start "$agent" --zone "$ZONE" --project "$PROJECT" --quiet >/dev/null
  fi
done

# 5. Join the agents. The token goes over ssh stdin, never on a command line.
gssh() { gcloud compute ssh "$1" --zone "$ZONE" --project "$PROJECT" --quiet --command "$2"; }
for agent in $K3S_AGENTS; do
  until gssh "$agent" true >/dev/null 2>&1; do sleep 5; done
  if gssh "$agent" 'systemctl is-active --quiet k3s-agent' >/dev/null 2>&1; then
    ok "$agent already joined"
    continue
  fi
  log "joining $agent"
  sudo cat "$DATA_DIR/server/node-token" | gssh "$agent" "read -r T; curl -sfL https://get.k3s.io \
    | sudo INSTALL_K3S_VERSION='$K3S_VERSION' K3S_URL='https://$SERVER_IP:6443' K3S_TOKEN=\"\$T\" sh -s - agent \
      --node-name '$agent' >/dev/null"
done

# 6. Wait for the nodes; agents get a soft taint so pods prefer crypto-vm and only the one-per-host pods
#    (Kafka broker, HDFS DataNode: required anti-affinity) and overflow (Spark executors) go to the small hosts.
k() { kubectl --context "$CTX" "$@"; }
for agent in $K3S_AGENTS; do until k get node "$agent" >/dev/null 2>&1; do sleep 3; done; done
k wait --for=condition=Ready nodes --all --timeout=300s >/dev/null
for agent in $K3S_AGENTS; do
  k taint nodes "$agent" cryptopipe/small-host=true:PreferNoSchedule --overwrite >/dev/null
  k label nodes "$agent" cryptopipe/host-size=small --overwrite >/dev/null
done
k label nodes "$SERVER_NAME" cryptopipe/host-size=large --overwrite >/dev/null
ok "K3s cluster ready: $(k get nodes --no-headers | awk '{printf "%s ", $1}')"
echo "next: PROFILE=k3s make cluster-up && PROFILE=k3s make build-images && PROFILE=k3s make deploy WITH_JOBS=1 ..."
