# Deployment

Owner: A (Platform). Platform details behind [architecture.md](architecture.md) section 4; scripts and
troubleshooting in [deploy/README.md](../deploy/README.md).

The whole pipeline runs on Kubernetes: kind on the laptops (`make cluster-up build-images deploy smoke`), the same
manifests with a `cloud` kustomize overlay on a managed cluster. Each layer has its own namespace. Operators
manage the stateful systems: Strimzi runs Kafka in KRaft mode and turns `KafkaTopic` resources, generated from
`cryptopipe.contracts.TOPICS`, into topics; the kubeflow spark-operator turns `SparkApplication` resources into
driver and executor pods. HDFS and Cassandra are StatefulSets with one PersistentVolumeClaim per pod. Every
application pod reads the same `CRYPTO_*` settings from the `cryptopipe-env` ConfigMap, so the code has no
cluster addresses in it.

```mermaid
flowchart LR
  laptop["Laptop<br/>127.0.0.1:9092 Kafka<br/>:9870 NameNode UI<br/>:18080 History Server<br/>:3000 Grafana"]

  subgraph kind["kind cluster crypto (1 control plane + 2 workers)"]
    subgraph kafka["ns kafka"]
      sop["Deployment strimzi-cluster-operator"]
      kc["Kafka crypto / KafkaNodePool dual<br/>pod crypto-dual-0 (controller+broker)<br/>PVC 10Gi"]
      ksvc["Svc crypto-kafka-bootstrap :9092<br/>NodePort 30092 / 30093"]
      eo["entity-operator, kafka-exporter"]
    end
    subgraph storage["ns storage"]
      nn["StatefulSet hdfs-namenode (1)<br/>PVC 10Gi"]
      dn["StatefulSet hdfs-datanode (2)<br/>PVC 20Gi each"]
      nnsvc["Svc hdfs-namenode :8020 :9870<br/>NodePort 30870"]
      dnsvc["headless Svc hdfs-datanode<br/>hdfs-datanode-i.hdfs-datanode..."]
      job["Job hdfs-init-lake"]
      cas["Cassandra (E)"]
    end
    subgraph spark["ns spark"]
      spop["spark-operator controller + webhook"]
      apps["SparkApplications (C, D)<br/>driver + executors"]
      hs["Deployment spark-history-server<br/>NodePort 31808"]
      cm1["ConfigMaps cryptopipe-env, hadoop-conf"]
    end
    subgraph ingest["ns ingest"]
      prod["producers (B)"]
    end
    subgraph monitoring["ns monitoring"]
      graf["Prometheus + Grafana (E)<br/>NodePort 30300"]
    end
  end

  laptop --> ksvc
  laptop --> nnsvc
  laptop --> hs
  laptop --> graf
  prod --> ksvc
  ksvc --> kc
  apps --> ksvc
  apps --> nnsvc
  apps --> dnsvc
  apps --> cas
  nnsvc --> nn
  dnsvc --> dn
  dn --> nnsvc
  job --> nnsvc
  hs --> nnsvc
  sop -.manages.-> kc
  spop -.manages.-> apps
  eo -.metrics.-> graf
```

This is the base `local` profile with the platform only. Since the scheduler merge a plain `make deploy` also
installs ns `query` (Trino, SQL over the Iceberg tables) and, in ns `serving`, the web API `crypto-api` with its
Redis cache, the price publisher and the web app `crypto-web`; `WITH_JOBS=1` adds the four streams, the five batch
job templates and ns `airflow` (Airflow, which suspends those schedules and runs the batch jobs as DAGs). The lake
tables are Iceberg in the catalog `lake`, with their metadata in the Hive Metastore. The full deployment (Hive
Metastore, streams, Airflow, Trino, web app, Streamlit + HPA, Loki, metrics-server, Schema Registry) is drawn in
[architecture.md](architecture.md) section 4; the deploy flags are in [deploy/README.md](../deploy/README.md).

**Addressing.** In-cluster clients use the contract names: `crypto-kafka-bootstrap.kafka:9092` and
`hdfs://hdfs-namenode.storage:8020`. The NameNode Service is a normal ClusterIP Service, so its address does not
change when the pod restarts. DataNodes register under their stable per-pod DNS names, which Spark pods in other
namespaces resolve through the headless Service. The laptop reaches Kafka through a NodePort listener that
advertises `127.0.0.1:9093`, and the UIs through NodePorts mapped by kind.

**Profiles.**

| | `local` | `local-ha` (team VM) | `lite` | `cloud` (not run yet) | `k3s` (T7, 3 hosts) |
|---|---|---|---|---|---|
| Nodes | 1 control plane + 2 workers | same as local | 1 + 1 | managed node pools | crypto-vm + 2 e2-standard-2 VMs (`make k3s-up`) |
| Kafka | 1 dual-role node, RF 1 | 3 brokers, RF 3, `min.insync.replicas=2` | 1 node | 3 nodes, RF 3, `min.insync.replicas=2` | as local-ha, one broker per host |
| HDFS | 1 NameNode, 2 DataNodes, replication 1 | 1 NameNode, 3 DataNodes, replication 3 | 1 DataNode | 3 DataNodes, replication 3 | as local-ha, one DataNode per host |
| Images | `kind_load` | `kind_load` | `kind_load` | registry | `k3s_load` (import into each node) |

**Resource requests (local profile, platform only).** Limits in parentheses. The sample SparkApplication adds
2 cores and 2 × 1.4 GiB (1 GiB heap + 384 MiB overhead) while it runs.

| Namespace | Workload | Replicas | CPU request | Memory request (limit) |
|---|---|---|---|---|
| kafka | strimzi-cluster-operator | 1 | 200m | 512Mi (1Gi) |
| kafka | crypto-dual-0 (broker + controller, heap 512m–1g) | 1 | 250m | 1Gi (1.5Gi) |
| kafka | entity-operator (topic + user operator) | 1 | 100m | 384Mi (768Mi) |
| kafka | kafka-exporter | 1 | 20m | 64Mi (128Mi) |
| storage | hdfs-namenode (heap 768m) | 1 | 200m | 512Mi (1Gi) |
| storage | hdfs-datanode (heap 512m) | 2 | 100m each | 384Mi each (768Mi) |
| storage | hdfs-init-lake Job (finishes) | 1 | 100m | 256Mi (512Mi) |
| spark | spark-operator controller + webhook | 1 + 1 | 150m | 192Mi (640Mi) |
| spark | spark-history-server | 1 | 100m | 512Mi (1Gi) |
| **total** | | | **~1.3 cores** | **~4.0 GiB** |

Added by a default `make deploy` (`WITH_TRINO=0` / `WITH_WEB=0` leave them out) and by `WITH_JOBS=1` (Airflow):

| Namespace | Workload | Replicas | CPU request | Memory request (limit) |
|---|---|---|---|---|
| query | trino (coordinator and worker in one pod) | 1 | 500m | 4Gi (4Gi) |
| serving | crypto-api, price-publisher, redis, crypto-web | 1 each | 220m in all | ~380Mi in all |
| airflow | scheduler, api-server, dag-processor (+ its PostgreSQL) | 1 each | 450m | ~2.1Gi (3Gi, 1.5Gi, 1Gi) |

The batch jobs come on top while they run; the largest is the gold executor (3g + 4g overhead, 1 core). On the
`k3s` profile everything above except the one-per-host Kafka broker and DataNode lands on crypto-vm, so `PROFILE=k3s`
moves two stream executors to the small hosts (`K3S_EXECUTOR_HOSTS`, [deploy/README.md](../deploy/README.md)).

# E: serving final milestone

Implementation owner: **Chi / chiiipk**. These instructions cover E1–E5. Only A has VM access; A runs the cluster
steps and returns the evidence. Code/tests do not certify a live deployment or completed final presentation.

The follow-up audit uses Python 3.11 / Java 17 / Spark 3.5, actual promtool 3.2.1, Helm 3.17.3 and
kubeconform 0.6.7 (including Spark Operator 2.5.2 schemas). Loki 3.7.0 and Alloy 1.9.2 also pass their native
configuration validators. Container builds, live Cassandra/HDFS and the full VM rehearsal still require A's
environment; these offline checks do not certify runtime deployment.
Latest full suite (2026-12-26, main after T9): 431 passed, 3 skipped. Audit result (2026-12-20): 324 unit tests passed,
9 GraphFrames tests skipped without its JAR, 3 cluster tests deselected; the E suite has 46 passing tests including actual promtool cases. Helm/kubeconform validated 105
resources with zero invalid/errors/skips. Ruff lint/format and native Loki/Alloy configuration checks passed.

## Local development

```bash
pip install -e '.[dev,serving]'
CRYPTO_TEST_GRAPHFRAMES=0 python -m pytest tests/unit/serving -q
SERVING_MODE=fixtures streamlit run src/cryptopipe/serving/app.py
```

Fixtures are explicitly synthetic. E's supplementary statistics/alert/mover fixtures are in
`src/cryptopipe/serving/fixtures`; the shared gold contracts/fixtures remain unchanged. Fixture return distributions
use the latest fixture date, autocorrelations/betas/correlations use available fixture history (shorter than 30 days).
Regenerate numerical E fixtures with `python -m cryptopipe.serving.fixture_stats`. This uses the Spark estimators,
not pandas' bias-corrected skewness/kurtosis or interpolated quantiles. E's displayed correlations are calculated
from the displayed hourly fixture series; model/market-graph fixtures are independent producer examples.

## E1: statistics and publication

```bash
crypto job run batch_stats --local --lake-root /tmp/crypto-lake --dates 2025-09-30 --export-serving
# On the VM, after building the Spark image (the job registry generates batch_stats.py):
kubectl apply -f deploy/spark/batch-stats.yaml
make batch-run JOB=batch-stats ARGS="--dates 2025-09-30 --write-cassandra --export-serving" WAIT=1
```

In the cluster it runs for yesterday as the `stats` task of Airflow's `gold_nightly` (00:30 UTC), after gold; with
`WITH_AIRFLOW=0` the operator's own schedule runs it at 01:10 UTC. Missing silver input is an explicit skip; missing requested dates
or stale existing gold raise an error. Gold keys/closes must also match the complete silver hours for output days.
Check logs/row counts; `COMPLETED` alone may mean a skip. With no hourly
gold yet, hourly closing returns are calculated from silver and the summary identifies the fallback. If gold
exists, the job uses it as required by contract v2. Run D's `batch_analytics --stage indicators` first when needed.

Binance 1m bars feed daily open/high/low/close, volumes, counts, VWAP, open-to-close log return and sample
volatility of consecutive-minute returns. The private HDFS view adds `n_bars`; historical days with fewer than
1,440 valid minutes are marked preliminary in the UI. This extra field is dropped before the Cassandra write.
Coinbase is excluded because `daily_stats` has no exchange key. Duplicate/misaligned keys and invalid closing
prices fail before joins. Hourly returns require complete 60-minute silver hours and consecutive hourly closes;
gold's return is recomputed from its closes so an upstream lag cannot bridge missing hours.
Hourly statistics include percentiles (1/5/50/95/99%), mean/stddev/skewness/excess kurtosis; 30-day autocorrelations
at exact lags 1/6/24 hours (pairwise Pearson estimator, not the global-mean Box-Jenkins ACF estimator); and
30-day beta = sample covariance with BTC / sample BTC variance. Stddev uses sample variance; skewness and
excess kurtosis use Spark SQL's uncorrected central moments. Quantiles use `percentile_approx` accuracy 10,000.
Gaps are not
treated as adjacent hours in the fallback/lag joins. Correlations align same-hour observations pairwise over
30 UTC days ending on the output date, with `symbol_a < symbol_b`; insufficient/constant pairs are omitted.
`n_obs` records actual coverage; a short input history is not claimed to contain a full 30 days. No future rows
are included. Do not feed duplicate (symbol,ts) records into the gold contract.

Outputs: `gold/correlations` matches the shared schema; `daily_stats`, `return_distribution`, `autocorrelation`
and `rolling_beta` are under `_profile/statistics/<name>/date=...`. Requested partitions are replaced even when
the new result is empty, preserving unrelated dates. Cassandra writes upsert `daily_stats` with existing keys.
They are not a transaction with HDFS; rerun the same dates after a failure.

`--export-serving` publishes immutable generation files under `_profile/serving/<generation>/`, then a manifest.
The manifest is published with Hadoop FileContext overwrite-rename on the same filesystem (atomic on HDFS).
Each table contains at most `--snapshot-limit` newest rows (default 10,000), with truncation and latest-date
metadata. Keep multiple generations while readers may use an old manifest. A can remove old generations after
the demo, retaining the active one; HDFS snapshots/backups are separate. This is not a cross-table transaction
or an atomic directory swap, and it does not assert equivalent rename semantics on S3. Publication time and
actual data dates are both shown.

## E2/E3: live app

```bash
# make build-images builds and loads cryptopipe-serving with the other images (the UI image needs no JVM)
make build-images
make deploy WITH_JOBS=1 WITH_SERVING=1 WITH_LOGGING=1     # + WITH_SCALING=1 for the HPA (1-4 replicas)
kubectl -n serving port-forward svc/market-app 8501:8501
```

The web app (`crypto-web`, deployed by default, `http://localhost:8088` after `make port-forward`) is the main UI: its
API reads the Iceberg tables through Trino and today's data from Cassandra and Kafka ([deploy/api/README.md](../deploy/api/README.md)).
Streamlit (`WITH_SERVING=1`) is the earlier UI and still reads the snapshots below.

Open http://localhost:8501. The service is internal; access through SSH/kubectl forwarding. Do not expose it
publicly without authentication. `SERVING_MODE=live` reads snapshots through WebHDFS and today's candles,
alerts and movers from Cassandra. The UI shows missing/stale/truncated data instead of invented zeros or
synthetic fallback. Historical Binance minute bars are strictly before today's UTC midnight; realtime owns
today onward. Daily summaries use batch for past days and preliminary realtime totals for today, avoiding
double counting. Coinbase only has realtime history. Cassandra queries are parameterized, time/partition
bounded, and limited; there is no full-table scan or `ALLOW FILTERING` in the app.

The base snapshot image uses the existing ConfigMap. `SECURE=1` installs the Cassandra `reader` Secret wiring
and extra WebHDFS network flows. HDFS simple-auth identity is `serving`; permissions must allow it to read
`/lake/_profile/serving` and ancestors. No changes to the shared data contracts are needed.

## E4: metrics, alerts and logs

```bash
WITH_LOGGING=1 bash deploy/monitoring/install.sh
kubectl -n monitoring port-forward svc/crypto-monitoring-alertmanager 9093:9093
kubectl -n monitoring port-forward svc/cryptopipe-loki 3100:3100
curl --fail http://127.0.0.1:3100/ready
```

Prometheus rules cover backlog >100k for 5 minutes, no input >5 minutes on Kafka ingestion queries (not quarantine),
missing progress metrics, unknown lag,
failed/skipped statistics, batch duration exceeding its daily schedule, stale batch pushes, repeated pod restarts,
MemoryPressure and available memory <10%. Thresholds are demo defaults, not an established service SLO.
Alertmanager receives alerts for inspection; no email/chat receiver is configured. Configure one separately if needed.

E's adapter is called by C's existing progress loop. It exposes port 8000 on the driver. Lag is the sum of
`latestOffset - endOffset` for Kafka partitions. If Spark omits latest offsets, lag is **unknown**, its gauge is
removed and availability becomes 0. It never uses Kafka committed consumer-group offsets as Spark progress.
Metrics failures do not stop the data query. Nonempty batches update last-input time. Short-lived statistics
push duration/success metrics to the internal Pushgateway; restart its empty state then run a batch to repopulate.

Loki uses a single PVC-backed process (2 GiB, 48h retention, not HA). Alloy reads only pipeline namespace pod
logs through the Kubernetes API with namespaced read-only RBAC; it has no Secret permissions or privileged
host mounts. Grafana provisions a Loki datasource. Example LogQL:
`{namespace="spark"} |= "streaming_batch"` or `{namespace="ingest"} |= "error"`.
The supplementary policies are applied only in secure mode, so a plaintext install is not accidentally isolated.
Alloy's local state is ephemeral; do not claim exactly-once log delivery or lossless collection across pod
recreation. Loki's 48h retention is a time policy, not a guarantee that every log stream fits its 2GiB PVC.

The plan records the earlier memory incident (high PSI, nodes NotReady, driver restarts); this is historical
context, not a new measurement. For lessons learned, attach incident timestamps, resource limits, node metrics,
pod events/logs, changes tried and measured recovery; do not present the plan's numbers as current experiment output.

References: [Alloy Kubernetes log source](https://grafana.com/docs/alloy/latest/reference/components/loki/loki.source.kubernetes/),
[Loki image configuration](https://grafana.com/docs/loki/latest/setup/install/docker/),
[Streamlit AppTest](https://docs.streamlit.io/develop/api-reference/app-testing/st.testing.v1.apptest).

## E5: A's clean-cluster rehearsal and handoff

### Demo narrative and evidence

The course asks for an end-to-end Lambda/Kappa system and Spark processing evidence, not a trading-screen
competition ([IT4043E guidelines](https://datalab.vn/teaching/it4043e-big-data-storage-and-processing)). A concise
presentation should answer one question: can historical and incoming market data produce traceable, consistent
views while the processing system remains observable?

Suggested order: problem/data volume and architecture (1 min); live source → Kafka → Spark → HDFS/Cassandra
with event timestamps (2 min); historical batch result, UTC cutover and no double count (1 min); E1 statistics
with units, coverage and `n_obs` (1 min); optional spread/ML/graphs with their assumptions (1–2 min); and
metrics, controlled failure/recovery and measured lessons learned (2 min). Use Spark plans/UI for joins,
partitioning, state and performance; UI screenshots alone do not demonstrate those Spark requirements.

Fixture mode demonstrates presentation and a small E2 ownership scenario, not ingestion throughput, exactly-once,
ML generalization or real arbitrage. The shown market/ML graph producer fixtures are independent examples,
not one verified joint run. In the final rehearsal, use actual outputs with consistent date/model versions.
Do not infer model quality from individual probabilities: B must provide chronological holdout metrics and
baselines, and distinguish blocked k-fold from forward-only validation. Do not infer simultaneous execution
from the union graph of arbitrage paths, or significance from a short-window correlation. The app exposes
coverage, sampling and source context to make those distinctions visible.

Statistical references: [Spark SQL functions](https://spark.apache.org/docs/3.5.6/sql-ref-functions-builtin.html),
[NIST's classical ACF definition](https://itl.nist.gov/div898/handbook/eda/section3/eda35c.htm),
[Hadoop FileContext overwrite rename](https://hadoop.apache.org/docs/r3.3.6/api/org/apache/hadoop/fs/FileContext.html),
[Spark source-progress offset definitions](https://spark.apache.org/docs/3.5.6/api/java/org/apache/spark/sql/streaming/SourceProgress.html).

### VM rehearsal

Use a disposable VM/cluster. `cluster-up` does not clean an existing cluster; first verify the target context
and that no existing cluster named `crypto` is present. Do not delete the team's data to simulate a clean run.

1. Record commit, VM CPU/RAM/disk, region, UTC time and versions. Run `make install lint test` with Python 3.11/
   Java 17 and `pip install -e '.[serving]'`. `bash deploy/monitoring/validate.sh` additionally needs Helm/kubectl/
   kubeconform. CI validates manifests and serving tests; a local skip is not a cluster pass.
2. `make cluster-up`, `make build-images` (includes the serving image). Run
   `make deploy WITH_JOBS=1 WITH_SERVING=1 WITH_LOGGING=1` (optionally `WITH_SCALING=1`, `SECURE=1`) and `make smoke`.
   Done on 2026-12-23 on a disposable cluster with every flag and `SECURE=1`: deploy 174 s, smoke 19/19, security
   checks 25/25, live gate PASS (results/T6/summary.txt).
3. Load/rebuild the chosen archive dates using the existing backfill runbook; run D's indicators/joins and E's
   statistics explicitly for those dates. Start live ingestion. Run B's ML/graph after their real inputs exist.
   C's alerts/top-movers remain C's responsibility; schema or fixture presence does not implement their producer.
4. Forward app/Grafana/Cassandra ports. Verify all app tabs and dataset timestamps, correlation symmetry/coverage,
   no duplicate cutover keys, Cassandra daily views, alerts/movers, nonempty live metrics, Alertmanager and Loki.
   Refresh snapshots after upstream ML/graph outputs change (rerun `batch_stats --export-serving` for the target date).
5. With `GRAFANA_PASSWORD` set as in the monitoring runbook, run `bash deploy/serving/evidence.sh`. It stores
   commit/worktree status, pods, jobs, events, app health/logs and the existing live gate under ignored
   `data/evidence/<UTC timestamp>`. Never publish credentials, Secret dumps or shell history.
6. Capture screenshots of six tabs and monitoring, and a backup screen recording with the same commit/data dates.
   Log the demo outcome and limitations. Tag `v1.0` only after the team reviews a successful live rehearsal.
