# Data

Owner: **D (Batch and data)**. Section 3 is the first local sample run; section 4 is the checkpoint dataset as loaded
into HDFS on the team VM (task A8); section 5 covers the gold analytics and the measured batch experiments; section 6
is what the lake on the K3s cluster holds today, and how it got there.

Layout, topics and tables are frozen in [contracts.py](../src/cryptopipe/contracts.py) (summary in
[architecture.md](architecture.md) section 6); this page describes the data that flows
through them.

## 1. Sources

| Source | Endpoint | Format | Limits | Lands in |
|---|---|---|---|---|
| Binance WebSocket (B) | `wss://stream.binance.com:9443/stream` (`<sym>@trade`, `<sym>@kline_1m`) | JSON | 24 h per connection | `raw.trades`, `raw.klines` |
| Coinbase WebSocket (B) | `wss://advanced-trade-ws.coinbase.com` (`market_trades`) | JSON | | `raw.trades` |
| CoinGecko (B) | `/api/v3/coins/markets` | JSON | free tier, < 10 calls/min | `ref.asset_meta` |
| Fear & Greed (B) | `https://api.alternative.me/fng/` | JSON | daily value | `ref.fear_greed` |
| **Binance archive (D)** | `https://data.binance.vision/data/spot/` | zipped CSV + `.CHECKSUM` (SHA256) | none (static files) | `bronze/archive_*` |

### Binance archive files

| Kind | URL pattern | Published | Columns (headerless CSV) |
|---|---|---|---|
| trades | `daily/trades/<SYM>/<SYM>-trades-YYYY-MM-DD.zip` | the next day | `id, price, qty, quote_qty, time, is_buyer_maker, is_best_match` |
| klines 1m | `monthly/klines/<SYM>/1m/<SYM>-1m-YYYY-MM.zip` | after the month ends | `open_time, open, high, low, close, volume, close_time, quote_volume, trades, taker_buy_volume, taker_buy_quote_volume, ignore` |
| klines 1m (current month) | `daily/klines/<SYM>/1m/<SYM>-1m-YYYY-MM-DD.zip` | the next day | same as monthly |

**Timestamp units.** Spot archive files use **microseconds** from 2025-01-01 (16 digits, e.g.
`1756684800178247`) and milliseconds before. Both the batch load (`transforms.archive.epoch_to_ms`) and the
replayer (`ingest.replay.to_ms`) normalize to ms **by magnitude** (`< 1e11` s, `< 1e14` ms, `< 1e17` us, else ns),
so mixed ranges load in one run. Event time in the lake is always UTC ms (`event_ts`).

`is_buyer_maker = true` means the taker sold, so `side = "sell"` (same rule as the live producer).

## 2. Batch layer data flow (owner D)

```mermaid
flowchart LR
  A[data.binance.vision] -->|crypto backfill download<br/>SHA256 verified, resumable| R[(raw CSV<br/>data/archive or lake raw/archive)]
  R -->|crypto replay<br/>N x real time| K[[Kafka raw.trades]]
  R -->|batch_load_archive| BA[(bronze/archive_trades<br/>bronze/archive_klines)]
  K -->|stream_bronze, owner C| BS[(bronze/trades<br/>bronze/klines)]
  BA --> S{{batch_silver<br/>parse, validate, dedupe}}
  BS --> S
  S --> ST[(silver/trades, silver/klines<br/>partitioned by date)]
  S --> SB[(silver.trades_bucketed<br/>16 buckets by symbol)]
  S --> Q[(quarantine/archive_trades<br/>quarantine/klines)]
  ST --> P[profile job -> _profile/ + this page]
```

| Step | Command | Output | Rerun |
|---|---|---|---|
| Download | `crypto backfill download --symbols BTCUSDT --kind trades --start 2025-09-01 --end 2025-09-02 --dest ./data/archive` | `data/archive/<kind>/<SYM>/<file>.csv` (+ `.CHECKSUM`) | skips files already verified |
| Checkpoint download | `make data-download` (30 days trades, 2 years 1m klines, tracked symbols; override `SYMBOLS`, `TRADES_START`, ...) | same | same |
| Replay | `crypto replay --path ./data/archive/trades --speed 50 [--rebase-time] [--dry-run]` | `raw.trades` (+ `dlq.ingest`) | |
| Load bronze | `crypto job run batch_load_archive [--local] --input <dir> [--kind klines]` | `bronze/archive_trades` / `archive_klines`, partition `date` = event date | replaces the date partitions it writes |
| Silver | `crypto job run batch_silver [--local] [--kind trades\|klines\|all] [--dates d1,d2 \| --recent-days N]` | `silver/trades`, `silver/klines`, `quarantine/archive_trades`, `quarantine/klines`, `silver.trades_bucketed` | replaces the date partitions it writes |
| Profile | `crypto job run profile [--local] [--raw ./data/archive] [--detail]` | Markdown on stdout, CSVs in `_profile/` | overwrites |

Without `--input` / `--raw`, `batch_load_archive` and `profile` use the lake landing zone `raw/archive/<kind>`
(`contracts.LAKE_RAW_ARCHIVE`), where the cluster download Job puts the CSVs.

**On the cluster** (runbook: [deploy/spark/backfill/README.md](../deploy/spark/backfill/README.md)):
`archive-download-job.yaml` (download + `hdfs dfs -put` into `/lake/raw/archive`) → `load-archive.yaml` →
`silver-rebuild.yaml` → `profile.yaml`, all on demand; the Airflow DAG `backfill` runs the same steps in chunks
([deploy/airflow/README.md](../deploy/airflow/README.md)). On the cluster the tables are Iceberg (`lake.bronze.*`,
`lake.silver.*`, `lake.gold.*`). `deploy/spark/batch-silver.yaml` is the hourly
`ScheduledSparkApplication` (`--recent-days 2`) applied by `make deploy WITH_JOBS=1`; with Airflow installed it is
suspended and the DAG `silver_hourly` runs it.

Rules the batch jobs follow:

* **Idempotent reruns**: the written `date` partitions are replaced (Parquet: dynamic partition overwrite; Iceberg:
  one overwrite snapshot for those dates); archive bronze takes `date` from event time,
  so loading the same files again rewrites the same partitions instead of appending.
* **No silent data loss**: `batch_load_archive` refuses to rewrite a date partition that holds symbols not in
  the current run (load all symbols of those days together, or pass `--replace-dates`).
* **One silver schema**: archive rows are stored in bronze as `Trade` / `Kline` JSON (`topic = "archive"`,
  `partition = -1`, `offset` = row number in the file), so silver parses stream and archive bronze the same way.
* **Lambda overlap**: stream and archive carry the same Binance trade ids; silver dedupes on
  `(exchange, symbol, trade_id)` (klines on `(exchange, symbol, interval, open_ts)`).
* **Quarantine, never drop**: rows failing `validate_trades` / `validate_klines` keep a `reason`. Invalid archive
  trades go to `quarantine/archive_trades`, klines to `quarantine/klines`. Invalid trades from stream bronze are
  only counted: `stream_ohlcv` (C) already wrote them to `quarantine/trades`, a streaming file sink that a batch job
  must never write into (`batch_silver` refuses any folder with `_spark_metadata`).
* **Sorted files**: silver is written one task per date, sorted by `symbol, event_ts` (row-group min/max
  statistics then prune by symbol and time).
* **Untracked symbols** (e.g. the extra kline symbols of the checkpoint target) are skipped by
  `batch_load_archive`: silver accepts only symbols in `conf/symbols.yaml`. Adding symbols is a contract change.

## 3. Local sample run (2025-10-22, laptop, `--local`)

BTCUSDT trades 2025-09-01..02 and BTCUSDT + ETHUSDT 1m klines 2025-08..09, downloaded from data.binance.vision
(6 s for 418 MB of CSV) and loaded into a `file://` lake. Output of `crypto job run profile --local --detail`
(per-day kline rows elided, every day has 1,440 candles):

| table | path | size | files |
|---|---|---|---|
| bronze_archive_trades | bronze/archive_trades | 121.1 MB | 2 |
| bronze_archive_klines | bronze/archive_klines | 14.0 MB | 91 |
| silver_trades | silver/trades | 51.6 MB | 2 |
| silver_klines | silver/klines | 9.0 MB | 61 |
| raw_archive_csv | ./data/archive | 417.9 MB | 12 |

Raw archive CSV 417.9 MB -> bronze archive Parquet 135.0 MB (ratio 0.32); silver trades are 51.6 MB for 391.7 MB
of trade CSV (ratio 0.13: typed columns compress far better than the JSON `value` kept in bronze). Sizes in MiB.

| symbol | date | rows | first event (UTC) | last event (UTC) | nulls |
|---|---|---|---|---|---|
| BTC-USDT | 2025-09-01 | 2,729,384 | 2025-09-01 00:00:00.178 | 2025-09-01 23:59:59.376 | 0 |
| BTC-USDT | 2025-09-02 | 2,596,328 | 2025-09-02 00:00:00.138 | 2025-09-02 23:59:59.579 | 0 |

| table | bronze rows | quarantined | duplicates removed | silver rows | null values | dates |
|---|---|---|---|---|---|---|
| trades | 5,325,712 | 0 | 0 | 5,325,712 | 0 | 2 |
| klines | 175,680 | 0 | 0 | 175,680 | 0 | 61 |

Timings (local[*], default 1 GB heap): `batch_load_archive` trades 30.9 s, klines 6.8 s; `batch_silver`
(trades + klines + bucketed table) 146.6 s; replay of one day (2.73 M trades) at full speed in dry-run 11.3 s
(about 240 k msg/s), and `--speed 50` keeps 49x real time.

## 4. Checkpoint dataset (measured on the team VM, 2026-12-21)

Built with `batch_load_archive`, then `batch_silver` (klines in one run, archive trades in three 10-day runs), then
`profile --detail`, on the kind cluster of the GCP e2-standard-8 VM (8 vCPU, 32 GB). Symbols: ADA, AVAX, BNB, BTC,
DOGE, ETH, LINK, LTC, SOL, XRP (all `-USDT`, Binance).

| Input | Dates | Files | Size |
|---|---|---|---|
| Raw archive CSV (`raw/archive`) | trades 2025-09-01..30, klines 2023-10-01..2025-09-30 | 540 | 26.7 GB |
| `bronze/archive_trades` | 30 days | 279 | 3.1 GB |
| `bronze/archive_klines` | 731 days | 4,053 | 400.4 MB |
| `bronze/trades` (live, both exchanges) | 2026-11-30..12-20, with gaps | 8,035 | 166.2 MB |

CSV to bronze Parquet ratio: 26.7 GB to 3.5 GB (0.13).

| Silver table | Bronze rows | Quarantined | Duplicates removed | Silver rows | Nulls | Dates | Size |
|---|---|---|---|---|---|---|---|
| `silver/trades` | 376,283,398 | 0 | 3,446,973 | 372,836,425 | 0 | 39 | 1.2 GB (39 files) |
| `silver/klines` | 10,540,721 | 0 | 3,516 | 10,537,205 | 0 | 742 | 274.7 MB |

Archive trades alone: 107,592,579 (09-01..10) + 121,921,206 (09-11..20) + 135,088,265 (09-21..30) = 364,602,050 rows.
Every symbol has 1,440 one-minute klines per archive day. Silver trades per symbol (all 39 days): ETH 101.5 M,
BTC 69.2 M, SOL 63.6 M, DOGE 40.3 M, XRP 33.8 M, BNB 33.5 M, AVAX 9.8 M, ADA 8.4 M, LTC 7.4 M, LINK 5.3 M.
The per symbol/day table is in `/lake/_profile/` (CSV, from `profile --detail`).

`batch_silver` before/after the single-parse fix (same 2 archive days, 28,467,754 rows, local[*] on the VM, 6 GB
driver): 1,410.4 s (20,184 rows/s) before, 283.2 s (100,522 rows/s) after, 4.98x faster, same output rows.

Live data: `bronze/trades` has the days 2026-11-30..12-02, 12-04..12-08, 12-15 and 12-19..12-21. The streams were
down from 2026-12-08 01:00 UTC until 2026-12-20; on restart only what Kafka still held (7-day retention) could be
read, so 12-09..12-14 and 12-16..12-18 are missing.

## 5. Gold analytics and batch experiments (D2–D4)

`batch_analytics` builds `gold/indicators_1m` and `gold/indicators_1h` from `silver/klines`, and
`gold/spread_1m` from live Binance/Coinbase trades, plus `gold/close_matrix_1h` (hourly closes pivoted to one
column per tracked symbol; the Streamlit app reads it for normalized closes). Indicator windows are computed with Spark window functions;
EMA and Wilder RSI retain per-symbol state in a grouped Pandas operation. `percentile_approx`, pivot/unpivot, and
a grouped-aggregate Pandas UDF for daily realized volatility are included; diagnostics are written under
`_profile/`. Add `--write-cassandra` in the cluster to upsert hourly indicators to Cassandra. A `--dates` filter
is applied after the window calculations, so a requested output day still has its preceding bars available for
warm-up.

```bash
crypto job run batch_analytics --local --stage indicators --lake-root /tmp/crypto-lake
crypto job run batch_analytics --local --stage joins --lake-root /tmp/crypto-lake
crypto job run batch_analytics --local --stage perf --lake-root /tmp/crypto-lake \
  --dates 2025-09-01,2025-09-02 --sample-rows 100000
```

The nightly gold step (Airflow `gold_nightly`, 00:30 UTC, after silver; job [deploy/spark/batch-gold.yaml](../deploy/spark/batch-gold.yaml)) runs
`--stage all --write-cassandra --reference-from-kafka --join-recent-days 2`: indicators and the close matrix, then the
joins with CoinGecko metadata and Fear & Greed read from the compacted `ref.*` topics instead of files (~12 + ~9 min
on the VM). Measured on the cluster: indicators_1m 10,549,291 rows, close_matrix_1h 17,603 hours x 10 symbols,
multi-join 10,266 rows (results/T3/summary.txt).

The joins stage prints formatted plans for sort-merge exchange spread. Pass `--metadata <contract-v2 AssetMeta
JSONL>` and `--fear-greed <contract-v2 FearGreed JSONL>` to also execute the broadcast metadata, AQE skew join
versus explicit salting, and multi-way reference-data join. The performance stage prints plans and stores
timings/counts in `_profile/performance/` for partition pruning, memory/disk cache, bucketed joins, AQE, CBO and
shuffle partition tuning. Run the full D4 matrix on the
team VM with the Hive Metastore enabled; the local sample is for checking plans and command behavior, not report
measurements. Measured on the VM with Hive (results/T2/summary.txt): pruning 1.58 s vs 5.75 s (12 vs 96 files),
cache 1.20 s uncached vs 0.90–1.16 s cached, bucketed join 17.38 s vs 18.83 s with 0 vs 2 Exchanges, CBO 9.84 ->
8.13 s, shuffle partitions 8 / 64 / 200 -> 3.12 / 2.43 / 3.19 s and AQE 1.31 s. Multi-day silver rebuilds:
1 / 7 / 30 days in 309 / 878 / 4,196 s (results/T1/data-scaling/summary.txt; flags in
[deploy/README.md](../deploy/README.md)).

## 6. The lake on the K3s cluster (2026-12-26)

**From Parquet to Iceberg (2026-12-25).** The lake moved from Parquet folders to Iceberg with the scheduler merge.
A one-off Spark job (not kept in the repo) copied every Parquet table of the K3s lake, and of the kind lake imported
under `/lake/_import/kind/`, into the matching `lake.*` Iceberg table, date by date, and checked the row count of every
date. For the four live tables (bronze and silver trades and klines) it copied only the dates before 2026-12-24;
`stream_bronze` re-read those from Kafka into a new checkpoint. Largest tables: `bronze.archive_trades` 364.6 M
rows, `bronze.trades` 30.9 M, `silver.trades` about 400 M, `silver.klines` and `gold.indicators_1m` about 10.6 M each.
The Parquet folders were left in place and are no longer read.

**Coverage** (10 tracked symbols):

| Data | Covered | Source |
|---|---|---|
| 1m klines (Binance) | 2023-10-01 → 2026-11-30 complete; December from the live stream | archive (monthly and daily files), loaded with the `backfill` DAG |
| Trades, Binance | 2025-09 and 2026-10-01 → 2026-11-29 complete; from 2026-11-30 from the live stream | archive, `backfill` DAG |
| Trades, Coinbase | from 2026-11-30 16:00, live stream only | no bulk archive exists |

**Gaps in the live data.** The live tables hold only what the stream recorded while the pipeline was up. In
December most hours of 12-02 → 12-19 are missing (the kind cluster was mostly stopped), plus shorter gaps on
12-01, 12-02 and 12-20 → 12-25, and 12-24 00:00 → 16:14 (between the kind cluster's last copied day and the start
of ingestion on K3s). For Binance these hours are being filled from the archive with the `backfill` DAG (klines
2026-12-01 → 12-25, trades 2026-11-30 → 12-25); silver dedupes the overlap with the live rows. Coinbase gaps stay, so
`gold.spread_1m` and the cross-exchange arbitrage cycles have no rows for those hours.

Check coverage per hour with Trino:

```sql
select exchange, date_trunc('hour', event_time) as hour, count(*) as trades
from lake.silver.trades where date >= date '2026-12-01' group by 1, 2 order by 2;
```

