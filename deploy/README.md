# deploy/

Kubernetes manifests, Helm values and scripts for the whole platform. Owner: **A (Platform)**, except
`cassandra/` and `monitoring/` (owner **E**), `ingest/` (owner **B**), `spark/stream-*.yaml` (**C**) and
`spark/batch-*.yaml` (**D**). Step-by-step setup: [docs/getting-started.md](../docs/getting-started.md).

```bash
make cluster-up        # kind cluster + namespaces + shared ConfigMap + Strimzi and spark-operator
make build-images      # cryptopipe-spark (+ :dev), -ingest, -hive, -serving, -airflow, -api and -web, loaded into kind
make deploy            # Kafka + topics, HDFS + lake folders, Hive Metastore, History Server, Cassandra, monitoring,
                       # in-cluster producers, Trino, the web API + Redis and the web app; flags below add the Spark
                       # jobs (and Airflow with them), Streamlit, Loki, scaling, Avro, security
make smoke             # PASS/FAIL/SKIP table: nodes, pods, topics, HDFS, Spark sample job, Cassandra
make port-forward      # NameNode UI, History Server, Spark driver UI, Grafana
make cluster-down      # delete the local kind cluster (asks first; YES=1 to skip)
```

The team runs all of this on one cloud VM: create it, bootstrap it, start/stop it and tunnel to it with
[vm/README.md](vm/README.md) (`deploy/scripts/vm-bootstrap.sh`, `make vm-start`, `make vm-tunnel`).

All targets take `PROFILE=local|local-ha|lite|cloud|k3s` (default `local`; the VM runs `local-ha`; `k3s` = 3 real hosts, below). The scripts are plain bash in `deploy/scripts/`
and run on Linux, macOS, WSL and Git Bash on Windows.

The whole system in one go (what the clean-cluster check in results/T6/summary.txt ran; 174 s for `deploy` once
the images are loaded):

```bash
make cluster-up build-images
make deploy WITH_JOBS=1 WITH_SERVING=1 WITH_LOGGING=1 [WITH_SCALING=1] [SECURE=1 | WITH_AVRO=1]
make smoke
```

| Flag | Adds |
|---|---|
| `WITH_JOBS=1` | the four streams (`spark/stream-*.yaml`, `spark/speed/stream-*.yaml`), the batch templates (`spark/batch-*.yaml`) and Airflow, which suspends those schedules and runs the batch jobs as DAGs ([airflow/README.md](airflow/README.md)) |
| `WITH_TRINO=0`, `WITH_AIRFLOW=0`, `WITH_WEB=0` | leave out Trino (Airflow then too: its quality checks are Trino SQL), Airflow (the operator then runs the batch schedules), or the web API and web app |
| `WITH_SERVING=1` | the Streamlit `market-app` in namespace `serving` (read by `monitoring/install.sh`) |
| `WITH_LOGGING=1` | Loki + Alloy, queried from Grafana |
| `WITH_SCALING=1` | metrics-server, the Streamlit HPA, Spark dynamic allocation for batch-silver/gold (below) |
| `SECURE=1` | Kafka TLS + SCRAM + ACLs, per-component identities, Cassandra auth, HDFS permissions, NetworkPolicies ([security/README.md](security/README.md)) |
| `WITH_AVRO=1` | Schema Registry and Avro on the raw topics (below); refused with `SECURE=1` |

Without flags `make deploy` deploys the platform only, and a later run without a flag removes what that flag added
(scaling, Avro) or keeps what the cluster runs (security).

## Prerequisites

| Tool | Tested with | Minimum |
|---|---|---|
| Docker (Desktop) | 29.2 | 24, with **≥ 12 GB RAM and 6 CPUs** for the VM (16 GB recommended; 8 GB works for `lite` only, tight for `local`) |
| kind | 0.33.0 (node image Kubernetes 1.37) | 0.27 |
| kubectl | 1.34 | 1.31 |
| helm | 4.3.1 | 3.14 |
| GNU make | 4.4 | 3.81 (Windows: `winget install ezwinports.make`) |
| Python | 3.11 venv (`make install`) | used by the generators and checks |
| Java | not needed on the laptop (everything runs in images) | |

Windows: `winget install Kubernetes.kind Helm.Helm ezwinports.make`. Run `make` from Git Bash.

## Profiles

| | `local` (default) | `local-ha` (the team VM) | `lite` | `cloud` (not run yet) | `k3s` (T7) |
|---|---|---|---|---|---|
| kind nodes | 1 control plane + 2 workers | same as local | 1 control plane + 1 worker | managed cluster (`KUBE_CONTEXT=...`) | no kind: K3s on crypto-vm + 2 e2-standard-2 VMs (`make k3s-up`) |
| Kafka | 1 dual-role node, RF 1 | 3 brokers (1 dual-role + 2), RF 3, `min.insync.replicas=2` | same as local | 3 nodes, RF 3, `min.insync.replicas=2` | as local-ha, one broker per host (required anti-affinity) |
| HDFS | 1 NameNode, 2 DataNodes, `dfs.replication=1` | 1 NameNode, 3 DataNodes, replication 3 | 1 DataNode, replication 1 | 3 DataNodes, replication 3 | as local-ha, one DataNode per host |

### Run on K3s across 3 hosts (`PROFILE=k3s`, T7)

`kind` puts every node on one machine. `PROFILE=k3s` runs the same stack on a real multi-host cluster: this VM as
K3s server plus two e2-standard-2 agent VMs (the free-trial quota of 12 vCPUs: 8 + 2 x 2). Run on crypto-vm:

```bash
docker stop crypto-control-plane crypto-worker crypto-worker2   # free kind's memory; kind and its data are kept
make k3s-up                    # mounts the scratch disk, installs K3s, creates/starts and joins the agent VMs (deploy/k3s/up.sh)
export PROFILE=k3s             # every target below now uses context k3s-crypto
make cluster-up && make build-images && make deploy WITH_JOBS=1 WITH_SERVING=1 WITH_LOGGING=1
make port-forward &            # History Server and Grafana on localhost (on K3s they are NodePorts 31808 / 30300)
make smoke
make k3s-down                  # stop the agent VMs (STOP_SERVER=1 also stops K3s here; UNINSTALL=1 removes it)
docker start crypto-control-plane crypto-worker crypto-worker2 && make vm-start   # back to kind
```

What the profile changes, all at deploy time (the manifests stay as they are):

* `build-images` imports the images into each node's containerd (`k3s ctr images import`, over `gcloud compute ssh`
  for the agents) instead of `kind load`.
* Kafka and HDFS use `overlays/k3s`: one broker and one DataNode per host (required pod anti-affinity), the KRaft
  controller (broker 0) preferring crypto-vm, the NodePort listener advertised on crypto-vm's internal IP.
* Spark jobs get `coreRequest: 500m` for driver and executors (`deploy/k3s/spark_requests.py`): kind lets each node
  claim all host CPUs, real nodes do not, and the 4 streams alone would reserve 8 CPUs for about 5.6 cores of use.
* The agents carry a `PreferNoSchedule` taint: pods prefer crypto-vm, the small hosts take the one-per-host pods and
  overflow executors. `SECURE=1` is refused with this profile (no `-secure` overlay for K3s yet).
* The same filter pins three stream executors to the small hosts (T9, T12): `stream-ohlcv` on crypto-k3s-2,
  `stream-market` and `stream-alerts` on crypto-k3s-3 (`K3S_EXECUTOR_HOSTS="<app>=<node> ..."` to change, empty for none). Trino, Airflow,
  the API and the web app all land on crypto-vm; with every stream executor there too, the 3g + 4g `batch-gold`
  executor fit no node and stayed Pending, which also held Airflow's one `spark_heavy` slot (2026-12-25). Moving the two
  executors (about 2.2 GiB each) frees room for it. Drivers are not placed.

Measured on 2026-12-24 (`results/T7/summary.txt`): deploy 527 s, smoke 19/19; 7-day batch_silver 876 s on one host
vs 751 s with 6 executors across 3 hosts; a batch next to the 4 streams does not schedule on one host and runs in
619 s on the small hosts; a host powered off under load: 0 of 900,000 acked messages lost, 0 duplicates or gaps in
bronze, no stream restart.

## Endpoints

| What | Inside the cluster | From the laptop |
|---|---|---|
| Kafka bootstrap | `crypto-kafka-bootstrap.kafka:9092` | `127.0.0.1:9092` (NodePort 30092; broker 0 is advertised as `127.0.0.1:9093`) |
| HDFS | `hdfs://hdfs-namenode.storage:8020` | NameNode UI `http://localhost:9870` (NodePort 30870) |
| Lake root | `hdfs://hdfs-namenode.storage:8020/lake` | n/a |
| Iceberg catalog `lake` (bronze, silver, gold tables) | Spark `lake.<namespace>.<table>`, Trino `lake.<namespace>.<table>`; metadata in the Hive Metastore, files under `/lake/warehouse/<namespace>.db/` | through Trino |
| Trino (read only, no login) | `trino.query:8080` | `kubectl -n query port-forward svc/trino 8080` |
| Airflow (user `admin`, password in Secret `airflow-secrets`) | `airflow-api-server.airflow:8080` | `kubectl -n airflow port-forward svc/airflow-api-server 8081:8080` ([airflow/README.md](airflow/README.md)) |
| Hive Metastore (A3) | `thrift://hive-metastore.storage:9083`, warehouse `hdfs:///lake/warehouse` | n/a ([hive/README.md](hive/README.md)) |
| Spark event logs | `hdfs://hdfs-namenode.storage:8020/spark-events` | History Server `http://localhost:18080` (NodePort 31808) |
| Grafana (E) | | `http://localhost:3000` (NodePort 30300) |
| Web app | `crypto-web.serving:8080` (nginx; `/api` is proxied to the web API) | `make port-forward`, then `http://localhost:8088` |
| Web API (FastAPI, Redis cache `redis.serving:6379`) | `crypto-api.serving:8000` | through the web app at `http://localhost:8088/api/...` ([api/README.md](api/README.md)) |
| Streamlit app (E, `WITH_SERVING=1`) | `market-app.serving:8501` | `kubectl -n serving port-forward svc/market-app 8501:8501`, then `http://localhost:8501` |
| Schema Registry (`WITH_AVRO=1`) | `http://schema-registry.kafka:8080/apis/ccompat/v7` | n/a |
| Spark images | `cryptopipe-spark:<git-sha>`, `:latest`; the streams run `:dev` (also tagged by `build-images`) | |
| Ingest, Hive, serving, Airflow, API, web images | `cryptopipe-{ingest,hive,serving,airflow,api,web}:<git-sha>` and `:latest` | |

Names follow `cryptopipe.config.Settings` / [common/cryptopipe-env.yaml](common/cryptopipe-env.yaml) exactly (short form `<svc>.<namespace>`). Do not mix in
`hdfs-namenode.storage.svc`: Hadoop treats a different authority as a different file system ("Wrong FS").

Use `127.0.0.1`, not `localhost`, for Kafka from a Windows laptop: `localhost` resolves to `::1` first and Docker
Desktop's IPv6 forwarding to kind hangs (librdkafka reports `Broker transport failure`). Put
`CRYPTO_KAFKA_BOOTSTRAP=127.0.0.1:9092` in your `.env`.

## Using the cluster (B, C, D, E)

* **Config:** every pod in `ingest`, `spark` and `serving` gets the cluster settings with
  ```yaml
  envFrom:
    - configMapRef: { name: cryptopipe-env }
  ```
  (source: [common/cryptopipe-env.yaml](common/cryptopipe-env.yaml)).
* **Kafka topics** are generated from `contracts.TOPICS` by [kafka/gen_topics.py](kafka/gen_topics.py); never
  create topics by hand (`auto.create.topics.enable=false`).
* **Lake folders** are generated from `contracts.LAKE_PATHS` by [hdfs/gen_lake_dirs.py](hdfs/gen_lake_dirs.py) and
  created by the `hdfs-init-lake` Job, owned by `spark`, mode 775.
* **Lake tables:** on the cluster `CRYPTO_LAKE_FORMAT=iceberg` (ConfigMaps `cryptopipe-env` and `stream-config`): the
  bronze, silver and gold tables of `contracts.ICEBERG_TABLES` are Iceberg tables in the catalog `lake`
  (`conf/spark-defaults.conf`), partitioned by `date`, one atomic snapshot per write. Jobs name a table by its
  contract path through `cryptopipe.common.lake` and do not see the format. Still plain files: `raw/archive` (CSV),
  `quarantine/*`, checkpoints, models, `gold/ohlcv_1m` and the stream handoff. Tests, `--local` and a job run with
  another `--lake-root` use Parquet folders. `iceberg_maintenance` (Airflow, 03:00) compacts small files and expires
  snapshots.
* **Spark jobs** run in namespace `spark` with ServiceAccount `spark` (created by the spark-operator chart). Copy
  [spark/examples/hdfs-check.yaml](spark/examples/) to `deploy/spark/stream-*.yaml` (C) or `batch-*.yaml` (D);
  entrypoints are `local:///opt/cryptopipe/jobs/<name>.py` (one per `cryptopipe.jobs.JOBS` entry). Cluster defaults
  from `conf/spark-defaults.conf` reach every job through the operator (ConfigMap `spark-defaults`); HDFS client
  config through ConfigMap `hadoop-conf` (`spec.hadoopConfigMap`).
* **Your own image:** `docker build ...` then `bash -c '. deploy/scripts/lib.sh; kind_load <image>'`
  (`kind load docker-image` fails on Docker Desktop's containerd image store, see Troubleshooting).
* **Security (A5, opt-in):** `make deploy SECURE=1` switches Kafka to TLS + SCRAM-SHA-512 with ACLs, gives each
  component its own Kafka/HDFS/Cassandra identity and adds NetworkPolicies; see [security/README.md](security/README.md).
  Clients build their options with `settings.kafka_client_config()` / `spark_kafka_options()` / `spark_cassandra_conf()`.
* **Autoscaling (T1, opt-in):** `make deploy WITH_SCALING=1` (with `WITH_JOBS=1 WITH_SERVING=1` for the parts that
  need them) runs [scaling/install.sh](scaling/install.sh) and changes nothing without the flag:
  * **metrics-server** (chart pinned in `scripts/lib.sh`, `--kubelet-insecure-tls` for kind's self-signed kubelet
    certificates): `kubectl top nodes`, `kubectl top pods -A`, and the resource metrics HPAs read.
  * **HPA for the Streamlit app** ([scaling/serving-hpa.yaml](scaling/serving-hpa.yaml)): CPU 60 % of the 100m request,
    1–4 replicas behind the one `market-app` Service. Load test: [scaling/serving-loadgen.yaml](scaling/serving-loadgen.yaml),
    then `kubectl -n serving get hpa market-app -w`.
  * **Spark dynamic allocation** for `batch-silver` (1–4 executors) and `batch-gold` (1–2: each executor needs
    3g + 4g overhead) added at apply time by [scaling/dynamic_allocation.py](scaling/dynamic_allocation.py): shuffle
    tracking (no external shuffle service on Kubernetes), `executorIdleTimeout` 30 s, `schedulerBacklogTimeout` 5 s.
    Override with `DA_JOBS="batch-silver.yaml:<max> ..."`, `DA_MIN_EXECUTORS`, `DA_MAX_EXECUTORS`. One-off runs
    (`make batch-run`) copy the live template, so they inherit it. A later `make deploy` without the flag removes it.
    Re-applying a schedule can start a missed run at once: check free memory first.
  * **Speed-layer scaling on Kubernetes** (not applied by deploy): `EXECUTORS=2 PARTITIONS="6 12" SPEEDS="10 50 100"
    bash deploy/scaling/stream-load.sh` replays archive trades into a fresh topic per run and measures the bronze
    query ([scaling/stream-load.yaml](scaling/stream-load.yaml)); results under `data/load/` (git-ignored).
  * **Multi-day silver rebuilds:** add `--write-partitions <8 x days>` to the batch_silver arguments. The default write
    is one task per date, and the date hash can put several days in one task (7 dates in 8 partitions land
    3/2/1/1), which OOM-kills a 2 GB executor. The flag range-partitions the write into balanced, sorted tasks.
    Also set `spark.sql.shuffle.partitions` to about 8 x days in the sparkConf: the manifest's 8 puts ~37M rows into
    each dedup task at 30 days and OOM-kills the executors (measured: 30 days, 364.6M rows, 4195.6 s at 240).
* **Avro (T5, opt-in):** `make deploy WITH_AVRO=1` (or `bash deploy/schema-registry/enable-avro.sh`) deploys the
  Schema Registry, registers the committed `.avsc` as `<topic>-value` subjects (BACKWARD) and sets
  `CRYPTO_KAFKA_VALUE_FORMAT=avro` on `stream-bronze` / `stream-ohlcv` first, then on the two producers. Pollers,
  `ref.*`, `alerts` and batch jobs stay JSON; the stream decoder passes JSON already in the topics through. Back
  to JSON: `bash deploy/schema-registry/disable-avro.sh` (producers first, streams after a drain). PLAINTEXT only.
* **Batch jobs (A4):** copy [spark/examples/batch-template.yaml](spark/examples/batch-template.yaml); start each job
  with `cryptopipe.common.orchestration.check_inputs` (missing input = logged skip, exit 0). The
  `ScheduledSparkApplication`s in `spark/batch-*.yaml` are the job definitions: with Airflow (the default) they stay
  suspended and every DAG task submits a copy of their template, so memory and cores are changed there. Rerun any job
  with `make batch-run JOB=<name> [ARGS="..."] [WAIT=1]`; load history with the `backfill` DAG.
* **Persistent catalog (D):** jobs that need Hive tables (`saveAsTable`, `bucketBy`, `ANALYZE TABLE` for CBO) add
  the three sparkConf lines from [hive/README.md](hive/README.md); everything else keeps Spark's in-memory catalog.
* **Install scripts:** `deploy/cassandra/install.sh`, `deploy/monitoring/install.sh` and `deploy/ingest/install.sh`
  are called by `make cluster-up` / `make deploy` when they exist, and skipped otherwise.

## Versions

| Component | Version | Pinned in |
|---|---|---|
| Strimzi operator (Helm OCI chart) | 1.3.0 (KRaft only, `kafka.strimzi.io/v1`) | `scripts/lib.sh` |
| Kafka | 4.3.1 | `scripts/lib.sh`, `kafka/base/kafka.yaml` |
| kubeflow spark-operator chart | 2.5.2 | `scripts/lib.sh` |
| Hadoop (HDFS) | `apache/hadoop:3.3.6` | `scripts/lib.sh`, `hdfs/base/*.yaml` |
| Spark | 3.5.9, Scala 2.12, Java 17, Python 3.11 | `docker/spark/Dockerfile` |
| Hive Metastore | `apache/hive:3.1.3` + PostgreSQL JDBC 42.7.4 (`cryptopipe-hive`), catalog in `postgres:16-alpine` | `docker/hive/Dockerfile`, `hive/*.yaml` |
| Iceberg | 1.10.2 (`iceberg-spark-runtime-3.5_2.12`) | `docker/spark/jars.txt` |
| Trino | `trinodb/trino:484` | `trino/trino.yaml` |
| Airflow | 3.2.2 (`apache/airflow:3.2.2-python3.12`), Helm chart 1.22.0 | `docker/airflow/Dockerfile`, `scripts/lib.sh` |
| Web API cache, web app | `redis:7.4-alpine`; Node 20 build, `nginx-unprivileged:1.28-alpine` | `api/redis.yaml`, `docker/web/Dockerfile` |

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `helm`: `open /d/...: The system cannot find the path specified` | Git Bash passes `/d/...` paths to native Windows tools | `lib.sh` uses `pwd -W` (`D:/...`) for `REPO_ROOT` |
| `kind load docker-image`: `ctr: content digest sha256:...: not found` | Docker Desktop containerd image store keeps multi-platform indexes | `kind_load` in `lib.sh` streams `docker save --platform linux/amd64` into each node |
| Laptop Kafka client: `Broker transport failure` / `Message timed out` | `localhost` → `::1` on Windows; IPv6 forwarding to kind hangs | use `127.0.0.1:9092`; the broker advertises `127.0.0.1:9093` |
| Strimzi operator restarts, `Stopped being a leader => exiting`, Kafka CR never Ready | lease renewal too slow on a busy laptop | single replica with `leaderElection.enable=false` (`kafka/install-operator.sh`) |
| `kubectl run ... timed out waiting for the condition` in check scripts | image pull / JVM start > 1 min on a busy node | `--pod-running-timeout=5m` in `kafka_cli` |
| Job pod `Completed` but Job stays `Running`; `kube-controller-manager` / `kube-scheduler` in CrashLoopBackOff (`leaderelection lost`) | etcd too slow while images build or pull (disk IO saturated) | new clusters run them with `leader-elect=false` (`kind/cluster*.yaml`); on an older cluster wait for IO to calm down (it recovers by itself) or recreate it |
| SparkApplication works but no event log / History Server empty / not UTC | in cluster mode the driver ignores the image's `spark-defaults.conf` | defaults are mounted into the operator controller (ConfigMap `spark-defaults`); rerun `bash deploy/spark/install-operator.sh` after editing `conf/spark-defaults.conf` |
| spark-operator: `mkdir /tmp/spark: read-only file system` | Helm `controller.volumes` replaces the chart's default `/tmp` volume | keep the `tmp` emptyDir in `spark/operator-values.yaml` |
| Hadoop client in a pod: `Wrong FS: hdfs://hdfs-namenode.storage.svc:8020/...` | mixed authorities | use exactly `hdfs://hdfs-namenode.storage:8020` |
| First `make deploy` takes 20+ min | images pulled by every node (`apache/hadoop` ~1 GB) | normal on slow networks; later runs ~6 min |
| NameNode in safe mode ("Resources are low on NN"), jobs fail to write | disk full: long-running streams' `.inprogress` event logs in `/spark-events` grow without bound | free host disk, `hdfs dfsadmin -safemode leave`; `/spark-events` at replication 1 on the VM; see results/incident-2026-12-23-disk-full.txt |
| Root disk of the VM near 100 % while the jobs are fine | kind's HDFS and Kafka volumes (`/var/lib/docker/volumes`) grow ~20 GB a day with replication 3 on one disk (161 GB on 2026-12-24) | check `df -h /` before restarting kind; free space or move the data first (results/T7/summary.txt) |
| `PROFILE=k3s`: crypto-vm has taint `node.kubernetes.io/disk-pressure`, nothing schedules | kubelet data on the nearly full root disk (`nodefs.available` < 10 %) | `deploy/k3s/up.sh` puts the K3s data dir and the kubelet root dir on the scratch disk (`/etc/rancher/k3s/config.yaml`) |
| `PROFILE=k3s`: smoke FAILs `grafana reachable` and the History Server check | on K3s these UIs are NodePorts (30300, 31808), not mapped to localhost:3000/18080 as on kind | run `make port-forward &` before `make smoke` |
| `PROFILE=k3s`: Spark executors `Pending`, `Insufficient cpu` | real nodes have only their own cores; the streams reserve most of crypto-vm | the profile requests 500m per pod; for a batch next to the streams the agents take the executors |
| Multi-day `batch_silver` rebuild: executors OOMKilled (exit 137) | several dates in one write task, or 8 shuffle partitions for tens of millions of rows | `--write-partitions` and `spark.sql.shuffle.partitions` of about 8 x days (Autoscaling bullet above) |
| `make smoke` fails "pods spark not ready" after the kind nodes were stopped and started | dead executor pods (`Unknown`/`Error`) of the stream attempts before the stop | `make vm-start` removes them (on any cluster), or `kubectl -n spark delete pod <those pods>`; the streams restart by themselves |
| A schedule fires at once after `make deploy WITH_JOBS=1` or un-suspending it | spark-operator starts a missed run (catch-up) | expected; check free memory before re-applying schedules next to a heavy job |
| Airflow task waits for hours, its executor `Pending` (`Insufficient memory`), the other DAGs queue behind it | the one `spark_heavy` slot is held by a job whose executor fits no node (batch-gold: 3g + 4g) | `PROFILE=k3s` moves two stream executors off crypto-vm (`K3S_EXECUTOR_HOSTS`, T9); elsewhere free memory or stop Trino for the run |
| batch-gold executor OOMKilled (exit 137) in the indicator step | the pandas EMA/RSI step holds a symbol's whole 1m history; more history (a klines backfill) means more memory | the executor has 1 core, so one symbol at a time (T9); more history needs more `memoryOverhead` |
| `check_silver` fails "newest trade is at most 2 hours old" | bronze is still catching up from Kafka (after a stream restart or a new checkpoint) | expected; the next hourly run passes once bronze is current |
| Airflow task fails `failed to submit spark application`, `timeout of 10000 ms ... 10.43.0.1:443` | the spark-operator runs spark-submit with a 100m CPU request; on a CPU-saturated node the JVM starts too slowly | transient: the task's retry submits again |

Sizing for the local profile (requests ~1.3 CPU, ~4 GiB; per-workload table): see
[docs/deployment.md](../docs/deployment.md). Measured on an 8 GB / 12 CPU Docker Desktop VM:
first `cluster-up` 15 min, rerun 2 min; `make deploy` 6 min on a warm cluster; `make smoke` 1.5 min.
