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

**Addressing.** In-cluster clients use the contract names: `crypto-kafka-bootstrap.kafka:9092` and
`hdfs://hdfs-namenode.storage:8020`. The NameNode Service is a normal ClusterIP Service, so its address does not
change when the pod restarts. DataNodes register under their stable per-pod DNS names, which Spark pods in other
namespaces resolve through the headless Service. The laptop reaches Kafka through a NodePort listener that
advertises `127.0.0.1:9093`, and the UIs through NodePorts mapped by kind.

**Profiles.**

| | `local` | `lite` | `cloud` (Q2) |
|---|---|---|---|
| Nodes | 1 control plane + 2 workers | 1 + 1 | managed node pools |
| Kafka | 1 dual-role node, RF 1 | 1 node | 3 nodes, RF 3, `min.insync.replicas=2` |
| HDFS | 1 NameNode, 2 DataNodes, replication 1 | 1 DataNode | 3 DataNodes, replication 3 |
| Images | `kind load` | `kind load` | registry |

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

# E: serving final milestone

Implementation owner: **Chi / chiiipk**. These instructions cover E1–E5. Only A has VM access; A runs the cluster
steps and returns the evidence. Code/tests do not certify a live deployment or completed final presentation.

Local validation (2026-12-20, Python 3.11 / Java 17 / Spark 3.5): 312 unit tests passed; 9 GraphFrames tests
skipped without its JAR and 2 Prometheus tests skipped without promtool; 3 cluster integration tests deselected.
Ruff lint/format, dashboard regeneration, YAML parsing and shell syntax checks passed. Helm/kubeconform,
container builds, live Cassandra/HDFS and the full VM rehearsal still require A/CI's environment.

## Local development

```bash
pip install -e '.[dev,serving]'
CRYPTO_TEST_GRAPHFRAMES=0 python -m pytest tests/unit/serving -q
SERVING_MODE=fixtures streamlit run src/cryptopipe/serving/app.py
```

Fixtures are explicitly synthetic. E's supplementary statistics/alert/mover fixtures are in
`src/cryptopipe/serving/fixtures`; the shared gold contracts/fixtures remain unchanged. Fixture return distributions
use the latest fixture date, autocorrelations/betas use available fixture history (shorter than 30 days).

## E1: statistics and publication

```bash
crypto job run batch_stats --local --lake-root /tmp/crypto-lake --dates 2025-09-30 --export-serving
# On the VM, after building the Spark image (the job registry generates batch_stats.py):
kubectl apply -f deploy/spark/batch-stats.yaml
make batch-run JOB=batch-stats ARGS="--dates 2025-09-30 --write-cassandra --export-serving" WAIT=1
```

The daily schedule is 01:10 UTC for yesterday. Missing silver input is an explicit skip; missing requested dates
or stale existing gold raise an error. Check logs/row counts; `COMPLETED` alone may mean a skip. With no hourly
gold yet, hourly closing returns are calculated from silver and the summary identifies the fallback. If gold
exists, the job uses it as required by contract v2. Run D's `batch_analytics --stage indicators` first when needed.

Binance 1m bars feed daily open/high/low/close, volumes, counts, VWAP, open-to-close log return and sample
volatility of consecutive-minute returns. Coinbase is excluded because `daily_stats` has no exchange key.
Hourly statistics include percentiles (1/5/50/95/99%), mean/stddev/skewness/excess kurtosis; 30-day autocorrelations
at exact lags 1/6/24 hours; and 30-day beta = sample covariance with BTC / sample BTC variance. Gaps are not
treated as adjacent hours in the fallback/lag joins. Correlations align same-hour observations pairwise over
30 UTC days ending on the output date, with `symbol_a < symbol_b`; insufficient/constant pairs are omitted.
`n_obs` records actual coverage; a short input history is not claimed to contain a full 30 days. No future rows
are included. Do not feed duplicate (symbol,ts) records into the gold contract.

Outputs: `gold/correlations` matches the shared schema; `daily_stats`, `return_distribution`, `autocorrelation`
and `rolling_beta` are under `_profile/statistics/<name>/date=...`. Requested partitions are replaced even when
the new result is empty, preserving unrelated dates. Cassandra writes upsert `daily_stats` with existing keys.
They are not a transaction with HDFS; rerun the same dates after a failure.

`--export-serving` publishes immutable generation files under `_profile/serving/<generation>/`, then a manifest.
Each table contains at most `--snapshot-limit` newest rows (default 10,000), with truncation and latest-date
metadata. Keep multiple generations while readers may use an old manifest. A can remove old generations after
the demo, retaining the active one; HDFS snapshots/backups are separate. A brief manifest read failure is
reported visibly and can be retried with Refresh. Publication time and actual data dates are both shown.

## E2/E3: live app

```bash
# Build/load on the x86 VM; the UI image needs no JVM.
docker build -f deploy/serving/Dockerfile -t cryptopipe-serving:latest .
kind load docker-image cryptopipe-serving:latest --name crypto
WITH_SERVING=1 WITH_LOGGING=1 make deploy WITH_JOBS=1
kubectl -n serving port-forward svc/market-app 8501:8501
```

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

Prometheus rules cover backlog >100k for 5 minutes, no input >5 minutes, missing progress metrics, unknown lag,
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

The plan records the earlier memory incident (high PSI, nodes NotReady, driver restarts); this is historical
context, not a new measurement. For lessons learned, attach incident timestamps, resource limits, node metrics,
pod events/logs, changes tried and measured recovery; do not present the plan's numbers as current experiment output.

References: [Alloy Kubernetes log source](https://grafana.com/docs/alloy/latest/reference/components/loki/loki.source.kubernetes/),
[Loki image configuration](https://grafana.com/docs/loki/latest/setup/install/docker/),
[Streamlit AppTest](https://docs.streamlit.io/develop/api-reference/app-testing/st.testing.v1.apptest).

## E5: A's clean-cluster rehearsal and handoff

Use a disposable VM/cluster. `cluster-up` does not clean an existing cluster; first verify the target context
and that no existing cluster named `crypto` is present. Do not delete the team's data to simulate a clean run.

1. Record commit, VM CPU/RAM/disk, region, UTC time and versions. Run `make install lint test` with Python 3.11/
   Java 17 and `pip install -e '.[serving]'`. `bash deploy/monitoring/validate.sh` additionally needs Helm/kubectl/
   kubeconform. CI validates manifests and serving tests; a local skip is not a cluster pass.
2. `make cluster-up`, `make build-images`, then build/load the serving image as above. Run
   `WITH_LOGGING=1 WITH_SERVING=1 make deploy WITH_JOBS=1` and `make smoke`.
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
