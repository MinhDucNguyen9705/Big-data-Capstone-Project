<!-- Owner: E (Serving and docs). -->
# Architecture

This describes the intended integrated deployment. Code/manifests existing in Git do not establish cluster
readiness. How to run it: [getting-started.md](getting-started.md). Platform details: [deployment.md](deployment.md).

## 1. Problem and 3V numbers
        
Crypto markets trade 24/7 on many exchanges. The system collects every trade and 1-minute candle from Binance
and Coinbase in real time, keeps the full history in a data lake, and serves both live candles (seconds of
latency) and historical analytics (indicators, statistics, correlations, MLlib models, graph analytics).

| V | Measured | Source |
|---|---|---|
| **Velocity** | Measured over 30 min of the whole stack (2026-12-22 15:52–16:22 UTC, live feeds): producers wrote 149 trades/s on average (max 237) with 42 ms (Binance) / 212 ms (Coinbase) event-to-Kafka lag and 0 delivery errors; stream-bronze processed up to 4,620 rows/s against 151 rows/s of input (~17× headroom); Kafka offset lag 0 in every sample; trigger durations 3–7 s on average (bronze trades 3.9 s, OHLCV candles 7.0 s), no alerts fired. Capacity (T1 load test on Kubernetes): a 2.6 M-trade backlog drains at 26.6k rows/s (1 executor, 6 partitions) to 52.8k rows/s (4 executors, 12 partitions). | Prometheus over the run window; T1/T4 run evidence (summary.txt per run) |
| **Volume** | On the cluster, 30 days of Binance archive trades for the 10 symbols (2025-09-01 to 09-30) are 364,602,050 rows; batch_silver rebuilt them in 4,196 s on 4 executors × 1 core (1 day 14.8 M rows, 7 days 73.2 M). The live feeds add ~149 trades/s (~12.9 M/day). | [data.md](data.md); results/T1/data-scaling/summary.txt |
| **Variety** | WebSocket JSON (2 exchanges, different schemas), REST JSON (CoinGecko metadata, Fear & Greed index), zipped CSV archives with a timestamp unit change (ms -> us in 2025) | [data.md](data.md) |

## 2. Lambda overview

```mermaid
flowchart LR
  subgraph Sources
    BWS[Binance WebSocket<br/>trade + kline_1m]
    CWS[Coinbase WebSocket<br/>market_trades]
    CG[CoinGecko REST]
    FG[Fear & Greed REST]
    ARC[data.binance.vision<br/>zipped CSV archive]
  end

  subgraph Ingest["Ingest (ns ingest)"]
    PB[producer-binance]
    PC[producer-coinbase]
    PG[poller CronJobs]
    DL[crypto backfill download]
  end

  subgraph Kafka["Kafka / Strimzi (ns kafka)"]
    T1[(raw.trades)]
    T2[(raw.klines)]
    T3[(ref.asset_meta<br/>ref.fear_greed)]
    TA[(alerts)]
    DLQ[(dlq.ingest)]
    SR[Schema Registry<br/>Apicurio, opt-in Avro]
  end

  subgraph Speed["Speed layer (Structured Streaming)"]
    SO[stream_ohlcv<br/>dedupe, 1m candles, latest price]
    SM[stream_market<br/>volatility, top movers complete mode]
    SA[stream_alerts<br/>stateful whale / spike / pump]
  end

  subgraph Batch["Batch layer (Iceberg tables on HDFS, scheduled by Airflow)"]
    SB[stream_bronze]
    BR[(HDFS bronze)]
    BLA[batch_load_archive]
    BS[batch_silver hourly :20]
    SI[(HDFS silver<br/>+ silver.trades_bucketed)]
    HM[Hive Metastore]
    BG[batch_gold 00:30, Airflow gold_nightly<br/>indicators, close matrix, joins]
    GO[(HDFS gold)]
    BST[batch_stats<br/>after gold]
    BML[batch_ml after gold<br/>GBT, KMeans]
    BGR[batch_graph after gold<br/>PageRank, arbitrage]
  end

  subgraph Serving
    CA[(Cassandra<br/>ohlcv_1m, latest_price, alerts,<br/>top_movers, indicators_1h,<br/>daily_stats, predictions)]
    TQ[Trino]
    PP[price-publisher]
    RD[(Redis<br/>cache, live prices)]
    API[Web API<br/>FastAPI, WebSocket]
    WEB[Web app<br/>Next.js]
    ST[Streamlit market-app<br/>HPA 1-4 replicas]
    GR[Grafana]
  end

  subgraph Ops["Monitoring and scaling"]
    PR[Prometheus + Alertmanager]
    LK[Loki + Alloy logs]
    MS[metrics-server<br/>opt-in WITH_SCALING]
  end

  BWS --> PB --> T1 & T2
  CWS --> PC --> T1
  CG & FG --> PG --> T3
  PB & PC & PG -. invalid .-> DLQ
  PB & PC -. Avro schemas .-> SR
  ARC --> DL --> BLA --> BR
  T1 --> SO --> CA
  SO -- deduped trades --> SA --> TA & CA
  SO -- gold/ohlcv_1m --> SM --> CA
  T1 & T2 --> SB --> BR
  BR --> BS --> SI
  BS -. catalog .-> HM
  SI --> BG --> GO
  T3 --> BG
  BG --> CA
  GO --> BST & BML & BGR
  BST & BML --> CA
  BML & BGR --> GO
  CA --> ST & GR
  GO --> ST
  GO --> TQ --> API
  CA --> API
  T1 --> PP --> RD <--> API --> WEB
  PR -. scrape .-> Ingest & Speed & Batch
  MS -. CPU .-> ST
```

* **Speed layer**: `stream_ohlcv` validates trades, deduplicates with a 2-minute watermark, then commits an
  internal Parquet handoff. Independent consumers update 1-minute Cassandra candles (30-second watermark),
  update latest prices with event-time write timestamps, and append finalized candles to HDFS gold. Default
  triggers are 10 seconds; latency includes multiple queries and must be measured. Finalization requires
  incoming event time to advance.
* **Batch layer**: `stream_bronze` lands every Kafka record unchanged in HDFS (the immutable master dataset);
  `batch_load_archive` adds years of history from the Binance archive with the same bronze columns;
  `batch_silver` rebuilds cleaned, deduplicated, typed tables hourly; the nightly jobs (batch_gold, batch_stats,
  batch_ml, batch_graph) build the gold tables and the Cassandra batch views from silver (schedules in
  [deploy/spark/README.md](../deploy/spark/README.md)).
  Airflow runs the schedules, stops gold when a quality check on silver fails, and does backfills
  ([deploy/airflow/README.md](../deploy/airflow/README.md)). Bronze, silver and gold are Iceberg tables, so a rebuilt
  day replaces the old one in one commit and readers never see half of it.
* **Web app**: the API joins today's candles from Cassandra with history from gold through Trino, and pushes live
  prices over a WebSocket. Redis only makes it faster: without it, every page still works
  ([deploy/api/README.md](../deploy/api/README.md), [web/README.md](../web/README.md)).
* **Serving layer**: Cassandra (query-first tables, partition = symbol x day) behind Grafana. The signed
  Cassandra datasource reads bounded date partitions; market ranges are limited to 24 hours. The current
  candle is provisional. Latest price displays its event timestamp independently of the time picker.
* **Monitoring**: Prometheus scrapes annotated producer pods, the driver UI's PrometheusServlet and Strimzi's
  Kafka Exporter. Grafana's separate pipeline dashboard does not treat missing series as zero. Kafka Exporter
  lag covers committed consumer-group offsets; Spark's checkpoint offsets need separate backlog analysis.

Why Lambda and not Kappa: the batch layer can rebuild every view from the immutable bronze data and years of
archive history, which a single replayed stream cannot do cheaply.

## 3. One trade, end to end

```mermaid
sequenceDiagram
  autonumber
  participant EX as Binance WS
  participant P as producer-binance
  participant K as Kafka raw.trades
  participant SO as stream_ohlcv
  participant SB as stream_bronze
  participant H as HDFS
  participant BS as batch_silver
  participant C as Cassandra
  participant G as Grafana

  EX->>P: {"e":"trade","t":5205379727,"T":1756684800178,...}
  Note over P: validate with pydantic Trade<br/>invalid -> dlq.ingest [D1]
  Note over P: reconnect: REST historicalTrades<br/>fromId=last+1 fills the gap [D2: overlap possible]
  P->>K: key=BTC-USDT, idempotent producer, acks=all [D3]
  par speed layer
    K->>SO: micro-batch every 10 s
    Note over SO: validate -> quarantine/ [D1]<br/>dedupe watermark 2 min [D4] -> durable Parquet handoff<br/>separate candle query: watermark 30 s [L1]<br/>window 1 min, open/close by min_by/max_by(event_ts,trade_id) [L2]
    SO->>C: foreachBatch upsert ohlcv_1m by PK [D5]<br/>latest_price with writetime = event time [L3]
    C->>G: CQL query every 30 s
  and batch layer
    K->>SB: micro-batch every 1 min
    SB->>H: bronze/trades/date=/hour= (append, exactly-once file sink) [D6]
    H->>BS: hourly, last 2 days
    Note over BS: validate -> quarantine/<br/>dropDuplicates(exchange,symbol,trade_id) [D7]<br/>late trades included: no watermark in batch [L4]
    BS->>H: silver/trades/date= (dynamic partition overwrite) [D8]
  end
```

Where duplicates (D) and late data (L) are handled:

| # | Place | Mechanism |
|---|---|---|
| D1 | producer / stream / batch | schema + quality rules; rejects go to `dlq.ingest` or `quarantine/` with a reason, never silently dropped |
| D2 | producer after reconnect | gap backfill may re-send trades already sent; tolerated, removed by D4/D7 |
| D3 | producer -> Kafka | `enable.idempotence=true`: broker discards retried batches |
| D4 | stream_ohlcv | `dropDuplicatesWithinWatermark` on the business key, state bounded by the watermark |
| D5 | stream_ohlcv -> Cassandra | upsert by primary key: retry rewrites cumulative candle values; updated_at/TTL can refresh; sinks are independent |
| D6 | stream_bronze | file sink + checkpoint: a batch is committed to `_spark_metadata` exactly once |
| D7 | batch_silver | `dropDuplicates` over all bronze sources (stream + archive overlap) |
| D8 | batch_silver | dynamic partition overwrite: reruns replace partitions instead of appending |
| L1 | stream_ohlcv | trades older than the 30 s watermark are dropped from the live candle (measured in B3) |
| L2 | ohlcv transform | open/close chosen by event time, so out-of-order arrival inside the window is harmless |
| L3 | latest_price | Cassandra write timestamp = event time: an older price can never overwrite a newer one |
| L4 | batch_silver | the batch view includes every late trade; it is the source of truth for history |

## 4. Deployment (kind, local-ha profile on the VM)

```mermaid
flowchart TB
  subgraph kind["kind cluster: control-plane + 2 workers (PROFILE=local-ha)"]
    subgraph ns_ingest["ns ingest"]
      D1[Deployment binance-producer]
      D2[Deployment coinbase-producer]
      CJ[CronJobs coingecko, fear-greed]
    end
    subgraph ns_kafka["ns kafka"]
      SO1[Strimzi operator]
      KB[Kafka 3 brokers<br/>dual-role x1 + broker x2, RF 3, min ISR 2]
      EO[Entity operator + Kafka Exporter]
      SRG[Deployment schema-registry<br/>opt-in WITH_AVRO=1]
    end
    subgraph ns_storage["ns storage"]
      NN[StatefulSet hdfs-namenode x1]
      DN[StatefulSet hdfs-datanode x3<br/>dfs.replication 3]
      CS[StatefulSet cassandra x1]
      HMS[Deployment hive-metastore<br/>+ StatefulSet hive-postgres]
    end
    subgraph ns_spark["ns spark"]
      OP[spark-operator + webhook]
      A1[SparkApplications stream-bronze,<br/>stream-ohlcv, stream-market, stream-alerts]
      A3[Batch SparkApplications started by Airflow: batch-silver hourly,<br/>batch-gold, batch-stats, batch-ml, batch-graph nightly<br/>dynamic allocation on silver/gold with WITH_SCALING=1]
      HS[Spark History Server]
    end
    subgraph ns_airflow["ns airflow"]
      AF[Airflow scheduler, API server,<br/>DAG processor, Postgres]
    end
    subgraph ns_query["ns query"]
      TR[Deployment trino x1]
    end
    subgraph ns_serving["ns serving"]
      WA[Deployments crypto-web, crypto-api,<br/>price-publisher, redis]
      APP[Deployment market-app Streamlit]
      HPA[HPA market-app<br/>CPU 60 %, 1-4 replicas]
    end
    subgraph ns_mon["ns monitoring"]
      PR[Prometheus + Alertmanager<br/>+ Pushgateway batch-metrics]
      GF[Grafana NodePort 30300]
      LK[Loki + Alloy]
    end
    MS[metrics-server, ns kube-system<br/>opt-in WITH_SCALING=1]
  end
  D1 & D2 & CJ --> KB
  D1 & D2 -. Avro .-> SRG
  A1 --> KB
  A1 & A3 --> NN & DN
  A3 -. catalog .-> HMS
  A1 & A3 --> CS
  A3 --> HS
  APP --> CS
  AF -. starts .-> A3
  AF -. checks .-> TR
  TR --> NN & HMS
  WA --> CS & TR & KB
  GF --> CS
  HPA --> APP
  MS -. resource metrics .-> HPA
  PR -. PodMonitors .-> D1 & D2 & A1 & KB
  LK -. pod logs .-> ns_ingest & ns_spark
  laptop[localhost:3000 / :8501] --> GF & APP
```

Memory budget: on the VM (e2-standard-8, 31 GB) the full local-ha stack with the four streams, monitoring, Loki and
Streamlit uses ~21 GiB in steady state (measured, T4 30-min run), which leaves room for one heavy batch job at a
time; jobs needing more than ~8 GiB of executors run with the streams paused (a 7-day rebuild next to the streams
froze the VM, T1). The original laptop `local` profile (one broker, two DataNodes) needs ~14 GiB for Docker.

## 5. Components

| Component | Technology | Role | Why chosen | Alternative considered |
|---|---|---|---|---|
| Producers | Python 3.11, `websockets`, `confluent-kafka`, pydantic v2 | WS/REST -> validated JSON -> Kafka | asyncio fits long-lived sockets; librdkafka idempotent producer; one model per topic | Kafka Connect HTTP source (no WS support), NiFi (heavy) |
| Message queue | Kafka (KRaft) via Strimzi | durable, replayable buffer between ingest and processing; decouples layers | replay for reprocessing, partitioning by symbol, operator-managed on K8s | Pulsar (smaller ecosystem in course), RabbitMQ (no log replay) |
| Stream processing | Spark Structured Streaming 3.5 | speed layer: OHLCV, dedupe, watermarking | one engine and one codebase for batch and stream; course requirement | Flink (better latency, second engine to learn) |
| Batch processing | Spark SQL / DataFrames | bronze -> silver -> gold, analytics, ML | same transforms as streaming, unit tested with local Spark | Hive on Tez, Trino (query only) |
| Table format | Iceberg 1.10 (Hive catalog) | bronze, silver and gold tables on HDFS | atomic overwrites, partition pruning, one table for Spark and Trino | Delta, Hudi, plain Parquet |
| Batch orchestration | Airflow 3.2 | backfills and every batch job; streams stay with the spark-operator | dependencies, reruns, quality gates | ScheduledSparkApplications (still the job templates) |
| Web app | FastAPI, Redis 7.4, Next.js 16 static export, TradingView Lightweight Charts | live candles, analytics and signals in the browser | static pages need no Node server; Redis is a cache only | extending Streamlit (one session per user on the server) |
| Interactive SQL | Trino 484 | quality checks and the serving API over the lake | no Spark session per query | Spark SQL, Hive |
| Distributed storage | HDFS 3.3 | master dataset, Parquet lake | course focus on distributed FS; data locality; block replication visible | MinIO/S3 |
| Serving DB | Cassandra 5.0.6 | low-latency reads of candles and latest prices | write-heavy time series, query-first modelling | MongoDB, Elasticsearch |
| Orchestration | Kubernetes (kind -> managed), spark-operator | run everything declaratively, restart on failure | same manifests locally and on cloud | Docker Compose |
| Monitoring | kube-prometheus-stack; Loki + Alloy (`WITH_LOGGING=1`) | metrics and alerts for producers, Kafka, Spark, batch jobs; pod logs | standard, PodMonitor CRDs, Grafana included; Loki is queried from the same Grafana | ELK (heavier, logs only) |
| Scaling (opt-in, `WITH_SCALING=1`) | metrics-server, HorizontalPodAutoscaler, Spark dynamic allocation | Streamlit 1–4 replicas on CPU 60 %; batch-silver 1–4 / batch-gold 1–2 executors with shuffle tracking; speed layer scaled by executors × Kafka partitions. Measured (T1): HPA 1→4 replicas in 63 s under load, back to 1 3.6 min after it ended (120 s window, 1 pod / 30 s); drained 2.6 M trades at 26.6k rows/s (1 executor, 6 partitions) to 52.8k rows/s (4 executors, 12 partitions); 4 × 1 core is 1.87× faster than 1 × 4 cores at 2 GB per executor; silver 1 → 7 → 30 days: 309 → 878 → 4196 s (14.8 M → 73.2 M → 364.6 M rows; near linear past 7 days at ~85k rows/s). Across 3 hosts (T7, K3s, `PROFILE=k3s`): 7 days 876 s on one host vs 751 s with 6 executors on 3 hosts (1.17×); a batch next to the 4 streams cannot schedule on one host and runs in 619 s on the two small hosts ([deploy/README.md](../deploy/README.md)) | resource metrics are the standard HPA input; dynamic allocation needs no external shuffle service on Kubernetes | KEDA on Kafka lag (extra operator), fixed executor counts (today's default) |
| Visualization | Grafana + Cassandra datasource; Streamlit `market-app` (`WITH_SERVING=1`) | Grafana: live candles, pipeline health; Streamlit: candles, indicators, statistics, spreads, predictions/clusters, graphs, alerts, top movers | Grafana: dashboards as code, no extra service; Streamlit: Python views over Cassandra and gold snapshots | Superset (needs SQL engine) |

## 6. Data contracts

The frozen contracts (symbols, message schemas, Kafka topics, lake layout, Cassandra tables, env vars) live in code:
[contracts.py](../src/cryptopipe/contracts.py), [schemas/](../src/cryptopipe/schemas/), [conf/symbols.yaml](../conf/symbols.yaml),
[cql/schema.cql](../cql/schema.cql) and [config.py](../src/cryptopipe/config.py); `crypto contracts show` prints them.
Summary:

| Topic | Key | Partitions | Value |
|---|---|---|---|
| `raw.trades` | canonical symbol | 12 | `Trade` |
| `raw.klines` | canonical symbol | 6 | `Kline` (closed candles) |
| `ref.asset_meta` | canonical symbol | 1, compacted | `AssetMeta` |
| `ref.fear_greed` | `yyyy-MM-dd` | 1, compacted | `FearGreed` |
| `alerts` | canonical symbol | 3 | `Alert` |
| `dlq.ingest` | source | 3 | `DlqRecord` |

Lake (`/lake`): `bronze/{trades,klines,archive_trades,archive_klines}`, `silver/{trades,klines}`, `gold/...`,
`quarantine/{trades,klines}`, `_checkpoints/`, `_profile/`, partitioned by `date` (and `hour` in stream bronze);
`_dev/<member>/` for experiments on the shared cluster, `models/` for MLlib pipelines, `warehouse/` for Hive tables.
Cassandra (`crypto`): `ohlcv_1m`, `latest_price`, `alerts`, `daily_stats`, `indicators_1h`, `top_movers`,
`predictions` ([cql/schema.cql](../cql/schema.cql)).

**Contract v2 (final milestone).** `contracts.GOLD_TABLES` defines each gold table's Spark schema, key and owner;
each has a fixture in `tests/fixtures/gold/` to build against until the real table exists.

| Gold table | Producer → consumers | Built from |
|---|---|---|
| `indicators_1m`, `indicators_1h` (OHLCV, VWAP, log return, SMA 20/50, EMA 12/26, RSI 14, Bollinger 20, volatility 20) | D → B, E | `silver/klines` |
| `spread_1m` (Binance vs Coinbase VWAP per minute, spread in bps) | D → B, E | live `bronze/trades` |
| `correlations` (30-day Pearson of 1h returns per pair) | E → B, E | `gold/indicators_1h` |
| `ml_predictions`, `coin_clusters` | B → E | `gold/indicators_1h`, Fear & Greed |
| `graph_pagerank`, `graph_components`, `arbitrage_cycles` | B → E | pair rates, `gold/correlations` |

Alert types (`Alert.type`): `whale_trade`, `volume_spike`, `pump_dump`. New settings: `CRYPTO_KAFKA_VALUE_FORMAT`
(`json` until the Avro migration, then `avro` with `CRYPTO_SCHEMA_REGISTRY_URL`; subjects `<topic>-value`, BACKWARD),
`CRYPTO_KAFKA_SASL_*` / `CRYPTO_KAFKA_SSL_CA_LOCATION` and `CRYPTO_CASSANDRA_USERNAME/PASSWORD` (from Secrets, A5),
`CRYPTO_HIVE_METASTORE_URI` (A3).

## 7. Status of the checkpoint plan

Everything planned at the checkpoint is built (diagrams above). The parts that are opt-in or limited:

| Part | Status |
|---|---|
| Gold tables, batch views in Cassandra, Hive Metastore | built: batch-gold (indicators, close matrix, joins), batch-stats, batch-ml, batch-graph; Hive Metastore on Postgres |
| Stateful detection, output modes, exactly-once drill | built: stream_alerts (`applyInPandasWithState`), stream_market (complete mode), C3 drill |
| Avro + Schema Registry | built, opt-in `WITH_AVRO=1`; the default stays JSON with `schema_version` |
| Autoscaling | built, opt-in `WITH_SCALING=1`: metrics-server, Streamlit HPA, Spark dynamic allocation |
| Security | built, opt-in `SECURE=1`: Kafka TLS + SCRAM + ACLs, NetworkPolicies, Cassandra auth ([deploy/security](../deploy/security)) |
| Replication, failure tests | local-ha on kind (Kafka RF 3, HDFS replication 3) and six drills; on 3 real hosts (T7, K3s) a host powered off under load lost 0 of 900,000 acked messages, left 0 duplicates or gaps in bronze and restarted no stream; single NameNode and single Cassandra node remain single points of failure |
| Managed cloud cluster | not done (the free-trial quota of 12 vCPUs leaves 4 next to the VM); instead a self-managed 3-host K3s cluster on GCP VMs, `PROFILE=k3s` (results/T7/summary.txt) |
