# Spark applications

Every pipeline job is a manifest here. `make deploy WITH_JOBS=1` applies all of them, each with its own
Kafka/HDFS/Cassandra identity under `SECURE=1` (`apply_pipeline_job` in `scripts/lib.sh`); the manual commands
below are for applying one at a time.

Tables named `bronze.*`, `silver.*`, `gold.*` are Iceberg tables in the catalog `lake` (`CRYPTO_LAKE_FORMAT=iceberg`,
[deploy/README.md](../README.md), Lake tables); the times are those of the Airflow DAGs, which run the batch jobs.

| Manifest | Job | Kind | When (UTC) | Writes |
|---|---|---|---|---|
| `stream-bronze.yaml` | `stream_bronze` | SparkApplication | always on, 1-min trigger | Iceberg `bronze.trades`, `bronze.klines` (checkpoint `_checkpoints/stream_bronze_iceberg`) |
| `stream-ohlcv.yaml` | `stream_ohlcv` | SparkApplication | always on, 10-s trigger | Cassandra `ohlcv_1m`, `latest_price`; gold `ohlcv_1m`; dedupe handoff |
| `speed/stream-market.yaml` | `stream_market` | SparkApplication | always on | Cassandra `top_movers` (complete mode); 5-min volatility Parquet under `_preview/volatility_5m` |
| `speed/stream-alerts.yaml` | `stream_alerts` | SparkApplication | always on | Kafka `alerts`, Cassandra `alerts` |
| `batch-*.yaml` | with Airflow installed these schedules are **suspended** and only serve as job templates ([../airflow](../airflow/README.md)); with `WITH_AIRFLOW=0` the operator runs them at their own `schedule` (00:30, 01:10, 01:30, 01:50) | | | |
| `batch-silver.yaml` | `batch_silver --recent-days 2` | ScheduledSparkApplication | `silver_hourly` at :20; first step of `gold_nightly` | Iceberg `silver.trades`, `silver.klines`; Hive `silver.trades_bucketed` |
| `batch-gold.yaml` | `batch_analytics --stage all --write-cassandra --reference-from-kafka` | ScheduledSparkApplication | `gold_nightly` 00:30, after silver and its checks | Iceberg `gold.indicators_1m/1h`, `close_matrix_1h`, `spread_1m`, joins; Cassandra `indicators_1h` |
| `batch-stats.yaml` | `batch_stats --yesterday --write-cassandra --export-serving` | ScheduledSparkApplication | `gold_nightly`, after gold | Iceberg `gold.correlations` and the statistics tables, Cassandra daily views, Streamlit snapshots |
| `batch-ml.yaml` | `batch_ml --stage all --write-cassandra` | ScheduledSparkApplication | `gold_nightly`, after gold | models, Iceberg `gold.ml_predictions`, `coin_clusters`; Cassandra `predictions` |
| `batch-graph.yaml` | `batch_graph --stage all --recent-days 2` | ScheduledSparkApplication | `gold_nightly`, after gold | Iceberg `gold.graph_pagerank`, `arbitrage_cycles`, `graph_components` |
| `udf-benchmark.yaml` | `udf_benchmark` | ScheduledSparkApplication, suspended | on demand (`make batch-run JOB=udf-benchmark`) | timings JSON under `_dev/b/udf_benchmark/` |
| `backfill/*.yaml` | archive download, `batch_load_archive`, silver rebuild, `profile` | Job / SparkApplication | by hand, or the `backfill` DAG | raw CSV, Iceberg `bronze.archive_*`, silver ([backfill/README.md](backfill/README.md)) |

In `gold_nightly` stats, ML and graph share Airflow's single `spark_heavy` slot with the hourly silver runs, so they
start one after another once gold is done, not at fixed times. Run any job once, or with other arguments:
`make batch-run JOB=<name> [ARGS="..."] [WAIT=1]` (examples in each manifest's header). With `WITH_SCALING=1`, batch-silver (1–4 executors) and batch-gold (1–2) use dynamic allocation.
Multi-day silver rebuilds need `--write-partitions` and more shuffle partitions ([deploy/README.md](../README.md), Autoscaling).
The batch-gold executor has one core (3g + 4g): its pandas indicator step holds one symbol's whole 1m history, and two
symbols at once were OOMKilled once silver/klines covered 2023-10 to now (T9).
The streams use the image tag `cryptopipe-spark:dev`, the schedules `:latest`; `make build-images` tags both.

## Speed layer: bronze and OHLCV

Manifests `stream-bronze.yaml`, `stream-ohlcv.yaml`, shared `stream-config.yaml` and `stream-rbac.yaml` (C,
coordinated with A).

Prerequisites: namespace `spark`, Spark Operator with the `SparkApplication` CRD, built/loaded
`cryptopipe-spark:dev` image, Kafka/topics, HDFS, Cassandra and applied `cql/schema.cql`.

1. Edit `stream-config.yaml` for the platform's service names and endpoints. Bronze and OHLCV inherit
   the Kafka value format and schema registry URL from the platform's `cryptopipe-env` ConfigMap.
   Without that ConfigMap they default to JSON. Restart both readers when the format changes.
2. Create `/spark-events` on HDFS and allow Spark's user (UID 185 in the image) to write it. Allow access to
   the configured lake/checkpoint roots too. Enable the History Server against that same event-log directory.
3. Apply RBAC and environment, then the applications:

```bash
kubectl apply -f deploy/spark/stream-rbac.yaml -f deploy/spark/stream-config.yaml
kubectl apply -f deploy/spark/stream-bronze.yaml -f deploy/spark/stream-ohlcv.yaml
kubectl get sparkapplications -n spark
kubectl logs -n spark -f stream-ohlcv-driver
```

Each application uses 1 driver and 1 executor. The stream drivers keep only 100 SQL executions, jobs and stages in their UI store (`spark.sql.ui.retainedExecutions` and friends): with the defaults (1,000) a micro-batch every few seconds slowly filled the stream-ohlcv driver until it was OOMKilled at its limit every 1-2 h (T12). The two together need about 5 GiB JVM heap plus overhead;
include Kafka/HDFS/Cassandra/monitoring when budgeting kind memory. Resource tuning belongs in these YAMLs.
Connector jars come from `docker/spark/Dockerfile`, never runtime downloads in job code.
The JSON batch progress log includes query, batch id, input rows, watermark, rows dropped by watermark,
state rows and duration. Spark metrics are available through the driver's Prometheus servlet; platform A/E
must configure scraping. Local file-stream runs: [docs/getting-started.md](../../docs/getting-started.md), step A7.

## Market views and alerts (C1 and C2)

Build the updated Spark image with the speed extra. Start these optional applications after
`stream-ohlcv` has written both the deduplicated trades and finalized Gold bars. They run separately
so a laptop can run just one additional application. From the repository root in Bash, use the
existing deployment helpers with the same SECURE setting as the base installation.

```bash
. deploy/scripts/lib.sh
k_apply_workloads -f deploy/spark/speed/stream-market.yaml --hadoop-user stream --cassandra-role writer
k_apply_workloads -f deploy/spark/speed/stream-alerts.yaml --kafka-user stream-ohlcv --hadoop-user stream --cassandra-role writer
```

For local Spark, set a fresh CRYPTO_LAKE_ROOT shared by all three jobs.

```bash
crypto job run stream_ohlcv --local --once --sink parquet --source tests/fixtures/trades_normalized.jsonl
crypto job run stream_market --local --once --sink parquet
crypto job run stream_alerts --local --once --sink parquet
```

- Market reads finalized Gold candles. Binance is the default board venue. Only one writer
  may own both boards. Each update replaces the 5m and 1h rankings, sorted by signed change
  from the first available open to the last close. Volatility uses the sample deviation of five
  consecutive 1m log(close/open) returns per venue and symbol, sliding by one minute.
  Its Parquet path defaults to `_preview/volatility_5m`. Use `--volatility-path` to specify a
  different destination before the first run. Use `--view movers` or `--view volatility` for a single view.
- Alerts read the deduplicated Parquet handoff, keyed by symbol. After the event-time watermark
  closes each minute, report the largest trade of at least USD 1M and count qualifying trades
  (two or more form a burst), volume at least 3 times the previous five complete minutes' mean,
  and signed moves of at least 5% from the current open or an earlier close within five minutes.
  Use `--whale-usd`, `--volume-ratio` and `--move-pct` to tune them. Cassandra upserts by key.
  Kafka delivery is at least once. Deduplicate by `alert_id` downstream.
- Local previews use `_preview/top_movers` and `_preview/alerts`. Idle sources do not advance
  watermarks. Short inputs may yield no full volatility window or no alerts. The streaming
  progress logs include state rows and bytes. Keep input files and matching checkpoints together.

## Driver metrics (C4)

The four manifests enable `--metrics`. Each driver serves the C and E metrics on one endpoint.
The monitoring stack's `cryptopipe-progress` job scrapes Bronze and OHLCV. For the additional
market and alert drivers, apply `kubectl apply -f deploy/spark/speed/metrics.yaml` after installing
the Prometheus Operator. Only on a cluster already using the platform's
SECURE=1 network policies, also apply `kubectl apply -f deploy/spark/speed/metrics-secure.yaml`.
Remove these extra policies before switching back to the plain profile. Port 8000 must match
CRYPTO_METRICS_PORT. For a local scrape, enable the flag and open /metrics on that port.

Grafana queries for E (select one Kafka-reading query so the same topic is not counted twice) include

```promql
crypto_stream_offset_lag{query="stream_ohlcv_dedupe"}
crypto_stream_partition_offset_lag{query="stream_ohlcv_dedupe"}
sum by (reason) (increase(crypto_stream_rejects_total[5m]))
max by (query) (crypto_stream_state_bytes)
max by (query) (crypto_stream_batch_duration_seconds)
```

The dashboard uses the query total only when all Kafka partitions have matching latest and end
offsets. Otherwise `crypto_stream_lag_available` is 0 and the total is absent. Per-partition
lag remains visible for known offsets. The last rejection counts are in `crypto_stream_batch_rejects`.
Inspect JSON `streaming_batch` logs for individual batches between Prometheus scrapes.
