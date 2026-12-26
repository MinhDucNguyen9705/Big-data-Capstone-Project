# deploy/spark/backfill/

Owner: **D (Batch and data)**. One-off jobs that load history into the lake. They are **not** applied by
`make deploy WITH_JOBS=1` (that only picks up the streams and `deploy/spark/batch-*.yaml`, the hourly and nightly schedules):
apply them by hand, in order, when you want to (re)load data.

**The usual way is now the Airflow DAG `backfill`** ([../../airflow/README.md](../../airflow/README.md)), which runs these
steps in chunks. The manual steps below still work without Airflow.

Prerequisites: `make cluster-up build-images deploy` (A), so namespace `spark`, the operator, ConfigMaps
`cryptopipe-env` / `hadoop-conf`, images `cryptopipe-spark` / `cryptopipe-ingest`, the Hive Metastore and the lake folders
(`hdfs-init-lake`, including `/lake/raw/archive`) exist.

| Step | File | What it does | Output |
|---|---|---|---|
| 1 | `archive-download-job.yaml` | `crypto backfill download` into a staging volume, then `hdfs dfs -put` | `/lake/raw/archive/<kind>/<SYMBOL>/*.csv` |
| 2 | `load-archive.yaml` | `batch_load_archive --kind trades` and `--kind klines` | Iceberg `lake.bronze.archive_trades`, `lake.bronze.archive_klines` |
| 3 | `silver-rebuild.yaml` | `batch_silver` over every bronze date | Iceberg `lake.silver.trades`, `lake.silver.klines`; `/lake/quarantine/{archive_trades,klines}`, `silver.trades_bucketed` |
| 4 | `profile.yaml` | `profile --detail` | driver log (Markdown for `docs/data.md`), `/lake/_profile/*` |

```bash
# 1. once per range: edit SYMBOLS/KIND/START/END in the Job (both containers' KIND), then
kubectl -n spark delete job archive-download --ignore-not-found
kubectl apply -f deploy/spark/backfill/archive-download-job.yaml
kubectl -n spark wait --for=condition=complete job/archive-download --timeout=2h
kubectl -n spark logs job/archive-download -c put

# 2-4. Spark applications (delete the previous object first: an application runs once per apply)
for app in load-archive silver-rebuild profile; do
  kubectl delete -f deploy/spark/backfill/$app.yaml --ignore-not-found
  kubectl apply -f deploy/spark/backfill/$app.yaml
  # wait until `kubectl -n spark get sparkapplications` shows COMPLETED before the next step
done
kubectl -n spark logs batch-profile-driver          # paste the Markdown into docs/data.md

# check (Trino, read only)
kubectl -n query exec -it deploy/trino -- trino --execute \
  "select date, count(*) from lake.silver.trades group by 1 order by 1 desc limit 10"
```

Notes:

* **Sizing.** The checkpoint dataset (30 days of trades for 10 symbols, about 15-20 GB of CSV, plus 2 years of
  1m klines, about 2 GB) does not fit one staging volume on a laptop: run the download Job per 3-5 trade days.
  Every step is idempotent, so a range can be downloaded and loaded again safely.
* **Memory.** Each Spark application here uses 1 driver (1 GB) and 1 executor (2 GB). On the laptop `kind`
  cluster run them one at a time and, for a big load, pause the streaming applications (C) first.
* **Bucketed table.** `silver-rebuild.yaml` and `../batch-silver.yaml` set `spark.sql.warehouse.dir` to
  `hdfs://hdfs-namenode.storage:8020/user/spark/warehouse`, so `silver.trades_bucketed` survives the pod.
* **Multi-day rebuilds** with more executors (how `results/T1/data-scaling` rebuilt 30 days, 364.6 M rows, in 70 min on
  4 executors x 1 core x 2 GB): add `--write-partitions <8 x days>` to the `batch_silver` arguments and set
  `spark.sql.shuffle.partitions` to about 8 x days; with the defaults, 7 days or more OOM-kill 2 GB executors.
* **What the DAG run looks like (K3s, 2026-12-25/26).** Klines 2025-10 → 2026-11 (3 chunks of 6 months): 82 min with
  the gold rebuild. Trades load in 3-day chunks of about 40 M rows; with `SPARK_SIZE`'s 2 executors x 6 GiB only one
  fits next to the streams, so a chunk takes about 13-19 min to load, and Airflow runs every `load` before the
  first `silver` (a load outranks its own silver step, which is downstream of it). Silver data therefore appears
  only in the second half of a long run.
* **Raw CSV stays.** The downloaded files stay under `/lake/raw/archive/<kind>/` at replication 3 (2 months of trades
  for 10 symbols: about 37 GiB, 110 GiB on disk). Silver is rebuilt from bronze, not from the CSV, and the CSV can be
  downloaded again, so they can be deleted once a range is loaded and checked.
* **Gold after a big load** rebuilds indicators from the whole of `silver.klines` (the `gold` task). The pandas step
  holds one symbol's full history; the batch-gold executor has 1 core for that reason (T9).
* **Coverage.** Binance only: Coinbase has no bulk archive, so its history starts with the live stream.
* **Quarantine.** `batch_silver` writes invalid archive trades to `quarantine/archive_trades` and never touches
  `quarantine/trades`, which is the streaming file sink of `stream_ohlcv` (C).
