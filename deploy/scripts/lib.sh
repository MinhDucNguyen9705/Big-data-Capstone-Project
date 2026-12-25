# Shared helpers for deploy/ scripts. Owner: A (Platform). Source it: `. "$(dirname "$0")/../scripts/lib.sh"`.
# Works in bash on Linux, macOS, WSL and Git Bash on Windows.

# Git Bash rewrites arguments that look like POSIX paths (/lake -> C:/Program Files/Git/lake) before they reach
# kubectl or docker. Turn that off for every script that sources this file.
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL='*'
# Python on Windows reads and writes files as cp1252 unless told otherwise; generated files (dashboards, topics)
# are UTF-8, so `--check` comparisons failed there. UTF-8 mode is already the default on Linux/macOS.
export PYTHONUTF8=1

# `pwd -W` (Git Bash) gives D:/path, which both bash and native Windows tools (helm.exe, kind.exe) accept.
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && { pwd -W 2>/dev/null || pwd; })"
DEPLOY_DIR="$REPO_ROOT/deploy"
CLUSTER_NAME="${CLUSTER_NAME:-crypto}"
PROFILE="${PROFILE:-local}"
KCTX="kind-$CLUSTER_NAME"
# T7: PROFILE=k3s runs on the 3-host K3s cluster from deploy/k3s/up.sh (context k3s-crypto, next to kind-crypto).
[[ "$PROFILE" == k3s ]] && KCTX="${K3S_CONTEXT:-k3s-crypto}"

# Pinned versions (one place, so the README and the scripts agree).
STRIMZI_CHART_VERSION="1.3.0"
KAFKA_VERSION="4.3.1"
KAFKA_IMAGE="quay.io/strimzi/kafka:${STRIMZI_CHART_VERSION}-kafka-${KAFKA_VERSION}"
SPARK_OPERATOR_CHART_VERSION="2.5.2"
AIRFLOW_CHART_VERSION="1.22.0"         # Airflow 3.2.2 (deploy/airflow, docker/airflow)
METRICS_SERVER_CHART_VERSION="3.14.0"   # metrics-server 0.9.0 (T1, deploy/scaling)
HADOOP_IMAGE="apache/hadoop:3.3.6"

if [[ -t 1 ]]; then
  _C_RESET=$'\033[0m'; _C_BLUE=$'\033[34m'; _C_GREEN=$'\033[32m'; _C_YELLOW=$'\033[33m'; _C_RED=$'\033[31m'
else
  _C_RESET=""; _C_BLUE=""; _C_GREEN=""; _C_YELLOW=""; _C_RED=""
fi

log()  { echo "${_C_BLUE}==>${_C_RESET} $*"; }
ok()   { echo "${_C_GREEN}ok${_C_RESET}  $*"; }
warn() { echo "${_C_YELLOW}warn${_C_RESET} $*" >&2; }
die()  { echo "${_C_RED}error${_C_RESET} $*" >&2; exit 1; }

# local-ha (A6): the local kind cluster with the cloud overlays' replication (3 brokers RF 3, 3 DataNodes).
# k3s (T7): the same replication on 3 real hosts (crypto-vm + 2 agent VMs), one broker and one DataNode per host.
case "$PROFILE" in
  local|local-ha|lite|cloud|k3s) ;;
  *) die "PROFILE must be local, local-ha, lite, cloud or k3s (got '$PROFILE')" ;;
esac
k3s_profile() { [[ "$PROFILE" == k3s ]]; }

require_tools() {
  local missing=()
  for t in "$@"; do command -v "$t" >/dev/null 2>&1 || missing+=("$t"); done
  ((${#missing[@]} == 0)) || die "missing tools: ${missing[*]} (see deploy/README.md, Prerequisites)"
}

# Python with cryptopipe importable (the repo venv if present).
python_bin() {
  if [[ -x "$REPO_ROOT/.venv/Scripts/python.exe" ]]; then echo "$REPO_ROOT/.venv/Scripts/python.exe"
  elif [[ -x "$REPO_ROOT/.venv/bin/python" ]]; then echo "$REPO_ROOT/.venv/bin/python"
  elif command -v python3 >/dev/null 2>&1; then echo python3
  else echo python
  fi
}

cluster_exists() { kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; }

# kubectl/helm always against the kind context unless KUBE_CONTEXT is set (cloud profile).
k() { kubectl --context "${KUBE_CONTEXT:-$KCTX}" "$@"; }
h() { helm --kube-context "${KUBE_CONTEXT:-$KCTX}" "$@"; }

# wait_for_rollout <namespace> <kind/name> [timeout]
wait_for_rollout() {
  local ns="$1" res="$2" timeout="${3:-300s}"
  log "waiting for $res in $ns (timeout $timeout)"
  k -n "$ns" rollout status "$res" --timeout="$timeout"
}

# run_if_exists <script> [args...]: run another member's install script only if it exists.
run_if_exists() {
  local script="$1"; shift
  if [[ -f "$REPO_ROOT/$script" ]]; then
    log "running $script"
    bash "$REPO_ROOT/$script" "$@"
  else
    log "skipped: $script does not exist yet"
    SKIPPED+=("$script")
  fi
}
SKIPPED=()

# kind_load <image...>: copy local images into every kind node. `kind load docker-image` fails with
# "content digest ... not found" when Docker Desktop uses the containerd image store, so stream a
# single-platform `docker save` into each node's containerd instead (no temp file on disk).
kind_load() {
  local img node
  for img in "$@"; do
    docker image inspect "$img" >/dev/null 2>&1 || docker pull -q "$img" >/dev/null
  done
  # One stream per node with every image: tags of the same image share layers, so they are sent once.
  for node in $(kind get nodes --name "$CLUSTER_NAME"); do
    docker save --platform linux/amd64 "$@" \
      | docker exec -i "$node" ctr --namespace=k8s.io images import --snapshotter=overlayfs - >/dev/null \
      || die "loading $* into $node failed"
    ok "loaded into $node: $*"
  done
}

# k3s_load <image...> (T7): the k3s counterpart of kind_load. Streams one `docker save` into the containerd of the
# server (this host) and of every agent VM (gcloud compute ssh). K3S_AGENTS, ZONE and PROJECT as in deploy/k3s/up.sh.
k3s_load() {
  local img agent
  for img in "$@"; do
    docker image inspect "$img" >/dev/null 2>&1 || docker pull -q "$img" >/dev/null
  done
  docker save --platform linux/amd64 "$@" | sudo k3s ctr images import - >/dev/null || die "loading $* into the k3s server failed"
  ok "loaded into $(hostname) (k3s server): $*"
  for agent in ${K3S_AGENTS:-crypto-k3s-2 crypto-k3s-3}; do
    docker save --platform linux/amd64 "$@" \
      | gcloud compute ssh "$agent" --zone "${ZONE:-asia-southeast1-b}" ${PROJECT:+--project "$PROJECT"} --quiet \
          --command 'sudo k3s ctr images import - >/dev/null' \
      || die "loading $* into $agent failed"
    ok "loaded into $agent: $*"
  done
}

# native_path <path>: a path that native Windows tools (kubectl.exe, helm.exe) can open; unchanged elsewhere.
native_path() { if command -v cygpath >/dev/null 2>&1; then cygpath -m "$1"; else echo "$1"; fi; }

# sync_hadoop_conf: copy core-site.xml/hdfs-site.xml from ConfigMap hdfs-config (storage) to ConfigMap
# hadoop-conf in namespace $1 (default spark), so Spark and Trino pods get the HDFS client config from the single
# source in deploy/hdfs.
sync_hadoop_conf() {
  local tmp f ns="${1:-spark}"
  tmp="$(native_path "$(mktemp -d)")"
  for f in core-site.xml hdfs-site.xml; do
    k -n storage get configmap hdfs-config -o go-template="{{index .data \"$f\"}}" >"$tmp/$f"
  done
  k -n "$ns" create configmap hadoop-conf --from-file="$tmp/core-site.xml" --from-file="$tmp/hdfs-site.xml" \
    --dry-run=client -o yaml | k -n "$ns" label --local -f - app.kubernetes.io/part-of=crypto-pipeline -o yaml \
    | k apply -f - >/dev/null
  rm -rf "$tmp"
  ok "ConfigMap hadoop-conf ($ns) synced from hdfs-config (storage)"
}

# sync_spark_defaults: conf/spark-defaults.conf -> ConfigMap spark-defaults, mounted into the spark-operator controller
# (operator-values.yaml): the defaults of every submitted job. The controller reads the folder on each submission, but
# the kubelet refreshes a mounted ConfigMap only about once a minute: wait until the controller sees the new file.
sync_spark_defaults() {
  local file="$REPO_ROOT/conf/spark-defaults.conf" want seen _
  k -n spark create configmap spark-defaults --from-file=spark-defaults.conf="$(native_path "$file")" \
    --dry-run=client -o yaml | k apply -f - >/dev/null
  if k -n spark get deployment spark-operator-controller >/dev/null 2>&1; then
    want="$(sha256sum <"$file" | cut -d' ' -f1)"
    for _ in $(seq 1 40); do
      seen="$(k -n spark exec deploy/spark-operator-controller -- sha256sum /etc/cryptopipe/spark-conf/spark-defaults.conf 2>/dev/null | cut -d' ' -f1 || true)"
      [[ "$seen" == "$want" ]] && break
      sleep 5
    done
    [[ "$seen" == "$want" ]] || warn "the spark-operator controller does not see the new spark-defaults.conf yet"
  fi
  ok "ConfigMap spark-defaults (spark) from conf/spark-defaults.conf"
}

# confirm "<question>": true when --yes was passed (ASSUME_YES=1) or the user types y.
confirm() {
  [[ "${ASSUME_YES:-0}" == 1 ]] && return 0
  [[ -t 0 ]] || die "$1: refusing without --yes in a non-interactive shell"
  read -r -p "$1 [y/N] " reply
  [[ "$reply" == y || "$reply" == Y ]]
}

# cql "<CQL>": run a query with cqlsh inside cassandra-0; as `admin` when Cassandra auth is on (A5: the pod has
# CASSANDRA_ADMIN_PASSWORD from Secret cassandra-admin), plain cqlsh otherwise. The password never leaves the pod.
cql() {
  k -n storage exec cassandra-0 -c cassandra -- bash -c \
    'if [ -n "${CASSANDRA_ADMIN_PASSWORD:-}" ]; then cqlsh -u admin -p "$CASSANDRA_ADMIN_PASSWORD" -e "$1"; else cqlsh -e "$1"; fi' \
    _ "$1"
}

# kafka_secure: true when the cluster runs the A5 security layer (SECURE=1: TLS + SCRAM listener, ACLs).
kafka_secure() {
  [[ "$(k -n kafka get kafka crypto -o jsonpath='{.spec.kafka.authorization.type}' 2>/dev/null)" == simple ]]
}

# secure_mode: SECURE=1 forces the A5 layer on, SECURE=0 off; unset = follow the cluster (on when Kafka already
# runs with ACLs), so a plain `make deploy` on a secured cluster never re-applies PLAINTEXT clients.
secure_mode() {
  case "${SECURE:-}" in 1) return 0 ;; 0) return 1 ;; *) kafka_secure ;; esac
}

# k_apply_workloads <-f file | -k dir> [secure_workload.py args...]: kubectl apply. In secure mode the manifests
# first get the client wiring (Kafka SASL_SSL env + CA mount, optional HADOOP_USER_NAME / Cassandra role) from
# deploy/security/secure_workload.py; the files in the repo stay PLAINTEXT.
k_apply_workloads() {
  local flag=$1 src=$2; shift 2
  local scale=0
  [[ "$flag" == -f ]] && dynamic_allocation_job "$src" && scale=1
  if secure_mode || ((scale)) || k3s_profile; then
    local json
    json="$(k apply --dry-run=client -o json "$flag" "$src")" || return
    if secure_mode; then json="$(python3 "$DEPLOY_DIR/security/secure_workload.py" "$@" <<<"$json")" || return; fi
    if ((scale)); then
      json="$(python3 "$DEPLOY_DIR/scaling/dynamic_allocation.py" --min "${DA_MIN_EXECUTORS:-1}" \
        --max "$(dynamic_allocation_max "$src")" <<<"$json")" || return
    fi
    if k3s_profile; then json="$(python3 "$DEPLOY_DIR/k3s/spark_requests.py" <<<"$json")" || return; fi
    k apply -f - <<<"$json"
  else
    k apply "$flag" "$src"
  fi
}

# T1 (opt-in): WITH_SCALING=1 adds Spark dynamic allocation (deploy/scaling/dynamic_allocation.py) to these batch
# jobs at apply time. DA_JOBS entries are <file>[:<maxExecutors>]; DA_MAX_EXECUTORS (default 4) applies otherwise and
# DA_MIN_EXECUTORS (default 1) to all. batch-gold is capped at 2: each of its executors needs 3g + 4g overhead for
# the pandas indicator step, so 4 would not fit next to the streams on crypto-vm. The manifests stay static.
scaling_mode() { [[ "${WITH_SCALING:-0}" == 1 ]]; }
DA_JOBS="${DA_JOBS:-batch-silver.yaml batch-gold.yaml:2}"
_da_entry() { local e; for e in $DA_JOBS; do [[ "${e%%:*}" == "$(basename "$1")" ]] && { echo "$e"; return 0; }; done; return 1; }
dynamic_allocation_job() { scaling_mode && _da_entry "$1" >/dev/null; }
dynamic_allocation_max() { local e; e="$(_da_entry "$1")"; [[ "$e" == *:* ]] && echo "${e#*:}" || echo "${DA_MAX_EXECUTORS:-4}"; }

# apply_pipeline_job <deploy/spark/stream-*.yaml | batch-*.yaml>: kubectl apply with the job's identity in secure
# mode (KafkaUser, HDFS user, Cassandra role); plain apply otherwise. Used by deploy-all.sh and vm-start.sh.
apply_pipeline_job() {
  case "$(basename "$1")" in
    stream-bronze.yaml) k_apply_workloads -f "$1" --kafka-user stream-bronze --hadoop-user stream ;;
    stream-ohlcv.yaml) k_apply_workloads -f "$1" --kafka-user stream-ohlcv --hadoop-user stream --cassandra-role writer ;;
    # C1/C2 (deploy/spark/speed, identities from deploy/spark/README.md): market reads gold bars from HDFS only,
    # alerts also publishes to the alerts topic
    stream-market.yaml) k_apply_workloads -f "$1" --hadoop-user stream --cassandra-role writer ;;
    stream-alerts.yaml) k_apply_workloads -f "$1" --kafka-user stream-ohlcv --hadoop-user stream --cassandra-role writer ;;
    batch-*.yaml) k_apply_workloads -f "$1" --kafka-user batch --hadoop-user batch --cassandra-role writer ;;
    *) k apply -f "$1" ;;
  esac
}

# kafka_boot: bootstrap address for kafka_cli commands (the PLAINTEXT listener, or the TLS + SCRAM one).
kafka_boot() { if kafka_secure; then echo crypto-kafka-bootstrap:9093; else echo crypto-kafka-bootstrap:9092; fi; }

# kafka_cli <command...>: run a Kafka CLI command in a throwaway pod (Strimzi image) inside the kafka namespace.
# The pod always has /tmp/client.properties, so callers pass `--command-config /tmp/client.properties` (or
# --consumer.config / --producer.config) and `--bootstrap-server "$(kafka_boot)"` in both modes. With SECURE=1 it
# authenticates as KafkaUser platform-tools (password and cluster CA mounted from Secrets, never printed);
# KAFKA_CLI_USER=<user> picks another KafkaUser (ACL tests), KAFKA_CLI_USER=none = TLS without credentials.
kafka_cli() {
  local props secure_vols="[]" secure_mounts="[]" user="${KAFKA_CLI_USER:-platform-tools}"
  if kafka_secure; then
    if [[ "$user" == none ]]; then
      props='security.protocol=SSL
ssl.truststore.type=PEM
ssl.truststore.location=/etc/kafka-ca/ca.crt'
      secure_vols='[{"name":"ca","secret":{"secretName":"crypto-cluster-ca-cert","items":[{"key":"ca.crt","path":"ca.crt"}]}}]'
      secure_mounts='[{"name":"ca","mountPath":"/etc/kafka-ca","readOnly":true}]'
    else
      props="security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"$user\" password=\"\$(cat /etc/kafka-user/password)\";
ssl.truststore.type=PEM
ssl.truststore.location=/etc/kafka-ca/ca.crt"
      secure_vols="$(jq -nc --arg u "$user" '[{name:"user",secret:{secretName:$u}},
        {name:"ca",secret:{secretName:"crypto-cluster-ca-cert",items:[{key:"ca.crt",path:"ca.crt"}]}}]')"
      secure_mounts='[{"name":"user","mountPath":"/etc/kafka-user","readOnly":true},
                      {"name":"ca","mountPath":"/etc/kafka-ca","readOnly":true}]'
    fi
  else
    props='security.protocol=PLAINTEXT'
  fi
  local name="kafka-cli-$RANDOM" overrides
  overrides="$(jq -n --arg name "$name" --arg image "$KAFKA_IMAGE" --arg props "$props" \
    --argjson vols "$secure_vols" --argjson mounts "$secure_mounts" --args '{spec: {
      volumes: $vols,
      containers: [{name: $name, image: $image, imagePullPolicy: "IfNotPresent", stdin: true, stdinOnce: true,
        volumeMounts: $mounts,
        command: (["sh", "-c", "cat > /tmp/client.properties <<PROPS\n\($props)\nPROPS\nexec \"$@\"", "sh"] + $ARGS.positional)}]}}' \
    -- "$@")"
  k -n kafka run "$name" --rm -i --restart=Never --quiet --pod-running-timeout=5m --image="$KAFKA_IMAGE" \
    --overrides="$overrides" </dev/null
}
