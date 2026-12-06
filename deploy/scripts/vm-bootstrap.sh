#!/usr/bin/env bash
# Prepare a fresh Ubuntu 24.04 VM to run the whole stack with kind (owner A, A1). Run ON THE VM, as your own user
# (it uses sudo). Idempotent: every step checks first, so rerunning it only fills in what is missing.
#
#   curl -fsSL https://raw.githubusercontent.com/MinhDucNguyen9705/Big-data-Capstone-Project/main/deploy/scripts/vm-bootstrap.sh | bash
#   # or, from a clone: bash deploy/scripts/vm-bootstrap.sh
#
# Installs: git, make, curl, jq, tmux, Python 3.11 + venv (deadsnakes; pyproject needs >=3.11,<3.12), Docker Engine,
# kind, kubectl, helm (versions below = deploy/README.md "Tested with"). Configures: docker group, Docker MTU = the
# network's MTU (GCP is 1460: with Docker's default 1500, big image pulls stall in docker and inside the kind nodes),
# Docker Hub mirror, inotify limits for a 3-node kind cluster. Then clones (or fast-forwards) the repo, runs
# `make install` and prints the next commands.
#
# Environment: REPO_URL, REPO_DIR (default ~/Big-data-Capstone-Project), REPO_BRANCH (default main), WITH_JAVA=1
# (JDK 17 for `crypto demo local` / local Spark tests), DOCKER_MIRROR (default https://mirror.gcr.io, empty = none).
set -euo pipefail

KIND_VERSION="${KIND_VERSION:-v0.33.0}"
KUBECTL_VERSION="${KUBECTL_VERSION:-v1.37.3}"
HELM_VERSION="${HELM_VERSION:-v4.3.1}"
REPO_URL="${REPO_URL:-https://github.com/MinhDucNguyen9705/Big-data-Capstone-Project.git}"
REPO_DIR="${REPO_DIR:-$HOME/Big-data-Capstone-Project}"
REPO_BRANCH="${REPO_BRANCH:-main}"
DOCKER_MIRROR="${DOCKER_MIRROR-https://mirror.gcr.io}"

log() { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
ok() { printf '\033[32mok\033[0m  %s\n' "$*"; }
warn() { printf '\033[33mwarn\033[0m %s\n' "$*" >&2; }
die() { printf '\033[31merror\033[0m %s\n' "$*" >&2; exit 1; }
SUDO=""; [[ $EUID -eq 0 ]] || SUDO="sudo"
IN_CONTAINER=0; [[ -f /.dockerenv || -f /run/.containerenv ]] && IN_CONTAINER=1   # test runs: no Docker, no sysctl
start=$(date +%s)

. /etc/os-release
[[ "${ID:-}" == ubuntu ]] || die "written for Ubuntu (24.04); found ${PRETTY_NAME:-unknown}"
[[ "${VERSION_ID:-}" == 24.04 ]] || warn "tested on Ubuntu 24.04; found $VERSION_ID"
ARCH="$(dpkg --print-architecture)"; [[ "$ARCH" == amd64 ]] || die "binaries below are amd64; found $ARCH"

# 1. Base packages and Python 3.11
missing=()
for p in git make curl jq tmux ca-certificates gnupg software-properties-common; do
  dpkg -s "$p" >/dev/null 2>&1 || missing+=("$p")
done
if ((${#missing[@]})); then
  log "apt: installing ${missing[*]}"
  $SUDO apt-get update -qq
  DEBIAN_FRONTEND=noninteractive $SUDO apt-get install -y -qq "${missing[@]}" >/dev/null
fi
ok "base packages"
if ! command -v python3.11 >/dev/null || ! python3.11 -c 'import venv, ensurepip' 2>/dev/null; then
  log "Python 3.11 from ppa:deadsnakes"
  $SUDO add-apt-repository -y ppa:deadsnakes/ppa >/dev/null
  DEBIAN_FRONTEND=noninteractive $SUDO apt-get install -y -qq python3.11 python3.11-venv python3.11-dev >/dev/null
fi
ok "$(python3.11 --version)"
if [[ "${WITH_JAVA:-0}" == 1 ]] && ! command -v java >/dev/null; then
  DEBIAN_FRONTEND=noninteractive $SUDO apt-get install -y -qq openjdk-17-jdk-headless >/dev/null
  ok "JDK 17"
fi

# 2. Docker Engine, docker group, daemon.json (MTU + mirror)
if ((IN_CONTAINER)); then
  warn "running in a container: Docker, daemon.json and sysctl steps skipped (test mode)"
else
  if ! command -v docker >/dev/null; then
    log "Docker Engine (get.docker.com)"
    curl -fsSL https://get.docker.com | $SUDO sh >/dev/null
  fi
  ok "docker $($SUDO docker version --format '{{.Server.Version}}' 2>/dev/null || echo '(daemon not running)')"
  if ! id -nG "$USER" | grep -qw docker; then
    $SUDO usermod -aG docker "$USER"; RELOGIN=1
    warn "added $USER to group docker: log out and in again before using docker without sudo"
  fi
  iface="$(ip route show default | awk '{print $5; exit}')"
  mtu="$(cat "/sys/class/net/$iface/mtu" 2>/dev/null || echo 1500)"
  want="$(jq -n --argjson mtu "$mtu" --arg mirror "$DOCKER_MIRROR" \
    '{"max-concurrent-downloads": 2} + (if $mtu < 1500 then {mtu: $mtu} else {} end)
     + (if $mirror != "" then {"registry-mirrors": [$mirror]} else {} end)')"
  have="$($SUDO cat /etc/docker/daemon.json 2>/dev/null || echo '{}')"
  if [[ "$(jq -S . <<<"$have")" != "$(jq -S --argjson w "$want" '. + $w' <<<"$have")" ]]; then
    if $SUDO docker ps -q --filter name=crypto- 2>/dev/null | grep -q .; then
      warn "/etc/docker/daemon.json differs from $want, but the kind cluster is running: not restarting Docker"
    else
      log "/etc/docker/daemon.json: merge $want, restart Docker"
      jq --argjson w "$want" '. + $w' <<<"$have" | $SUDO tee /etc/docker/daemon.json >/dev/null
      $SUDO systemctl restart docker
    fi
  fi
  ok "Docker daemon: network MTU $mtu, mirror ${DOCKER_MIRROR:-none}"
fi

# 3. kind, kubectl, helm (pinned)
install_bin() {  # <name> <url> [tar member]
  local tmp; tmp="$(mktemp -d)"
  if [[ -n "${3:-}" ]]; then curl -fsSL "$2" | tar xz -C "$tmp"; $SUDO install -m 0755 "$tmp/$3" "/usr/local/bin/$1"
  else curl -fsSLo "$tmp/$1" "$2"; $SUDO install -m 0755 "$tmp/$1" "/usr/local/bin/$1"; fi
  rm -rf "$tmp"
}
kind version 2>/dev/null | grep -q "kind $KIND_VERSION " \
  || install_bin kind "https://kind.sigs.k8s.io/dl/$KIND_VERSION/kind-linux-amd64"
kubectl version --client 2>/dev/null | grep -q "Client Version: $KUBECTL_VERSION$" \
  || install_bin kubectl "https://dl.k8s.io/release/$KUBECTL_VERSION/bin/linux/amd64/kubectl"
helm version --short 2>/dev/null | grep -q "^$HELM_VERSION+" \
  || install_bin helm "https://get.helm.sh/helm-$HELM_VERSION-linux-amd64.tar.gz" linux-amd64/helm
ok "kind $KIND_VERSION, kubectl $KUBECTL_VERSION, helm $HELM_VERSION"

# 4. Kernel limits (kind with ~60 pods: "too many open files" without them)
if ((!IN_CONTAINER)); then
  conf=$'fs.inotify.max_user_watches=524288\nfs.inotify.max_user_instances=512'
  if [[ "$(cat /etc/sysctl.d/99-kind.conf 2>/dev/null)" != "$conf" ]]; then
    printf '%s\n' "$conf" | $SUDO tee /etc/sysctl.d/99-kind.conf >/dev/null
    $SUDO sysctl --system >/dev/null
  fi
  ok "inotify: $(sysctl -n fs.inotify.max_user_watches) watches, $(sysctl -n fs.inotify.max_user_instances) instances"
fi

# 5. Repository: clone, or fast-forward a clean checkout (never touches local changes)
if [[ ! -d "$REPO_DIR/.git" ]]; then
  log "cloning $REPO_URL ($REPO_BRANCH) into $REPO_DIR"
  git clone -q --branch "$REPO_BRANCH" "$REPO_URL" "$REPO_DIR"
elif [[ -n "$(git -C "$REPO_DIR" status --porcelain --untracked-files=no)" ]]; then
  warn "$REPO_DIR has uncommitted changes: not updating it"
elif git -C "$REPO_DIR" fetch -q && git -C "$REPO_DIR" merge -q --ff-only '@{upstream}' 2>/dev/null; then
  ok "repo fast-forwarded ($(git -C "$REPO_DIR" branch --show-current) @ $(git -C "$REPO_DIR" rev-parse --short HEAD))"
else
  warn "$REPO_DIR could not be fast-forwarded (no upstream, diverged or offline): left as it is"
fi
cd "$REPO_DIR"
[[ -f .env || ! -f .env.example ]] || cp .env.example .env
log "make install PYTHON=python3.11 (log: /tmp/vm-bootstrap-install.log)"
make -s install PYTHON=python3.11 >/tmp/vm-bootstrap-install.log 2>&1 \
  || { tail -20 /tmp/vm-bootstrap-install.log; die "make install failed (full log: /tmp/vm-bootstrap-install.log)"; }
ok "$(.venv/bin/python --version) in $REPO_DIR/.venv, cryptopipe installed"

ok "VM bootstrap done in $(($(date +%s) - start)) s"
cat <<EOF

Next (on the VM, inside tmux: \`tmux new -s crypto\`), see deploy/vm/README.md:
${RELOGIN:+  exit                                   # first: log out and in again (docker group)
}  cd $REPO_DIR
  make cluster-up                        # kind cluster, namespaces, Strimzi, spark-operator
  make build-images                      # then: docker tag cryptopipe-spark:latest cryptopipe-spark:dev
  bash -c '. deploy/scripts/lib.sh; kind_load cryptopipe-spark:dev'
  make deploy WITH_JOBS=1                # PROFILE=local-ha for 3 brokers / 3 DataNodes
  make smoke
EOF
