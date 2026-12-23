# tests/integration/

Tests that need a running cluster (Kafka, HDFS, Cassandra). Mark every test with `@pytest.mark.integration`;
they are excluded from `make test` and run with `make test-integration`. Each owner adds tests for their layer.

## Speed layer release checks (C1–C4)

Use **disposable services** with no concurrent producers or jobs. The tests insert records into
`raw.trades`, `raw.klines` and `alerts`, upsert Cassandra and replace leaderboard partitions.
Use a test keyspace initialized from `cql/schema.cql`, a fresh HDFS prefix, and Kafka with permissions
to create and remove temporary load-test topics. Set the CRYPTO_* settings for these services.
The checkout and connector jars must be available to the local Python driver and its child process.
Run from the repository root on the measurement VM with Python 3.11, Java 17 and a fresh terminal.

```bash
make install
source .venv/bin/activate
export CRYPTO_SPEED_TEST_LAKE_ROOT="${CRYPTO_LAKE_ROOT:?set a disposable HDFS root}/_dev/c/check-$(date +%s)"
export PYSPARK_SUBMIT_ARGS="--jars $(find "${CONNECTOR_DIR:?set the directory of pinned Spark connector jars}" -name '*.jar' | paste -sd, -) pyspark-shell"
python -m pytest -s -m integration tests/integration/test_speed_layer.py tests/integration/test_market_alerts.py
python -m pytest -s -m integration tests/integration/test_exactly_once.py
python -m pytest -s -m integration tests/integration/test_watermarks.py
python -m pytest -s -m integration tests/integration/test_stream_load.py
```

C3 interrupts only its own child driver after Cassandra accepts the candle but before the Spark
commit. A successful run verifies the redelivered batch, the next update, the exact partition/offset
set in Bronze, the committed source offsets and the finalized Gold row. The JSON timing includes
relaunching and draining both jobs. Record the Spark Operator restart separately using the
platform drill in [deploy/drills](../../deploy/drills/README.md). Keep evidence from the checkpoint's
memory-pressure restarts separate from controlled timings. On the historical run, capture the
driver restart count and node conditions from retained logs where available.

The watermark comparison uses three ordered files of unique events and varies only the candle
watermark. Record dropped **trades** from input minus accepted candles' total trades, Spark operator
drops, retained rows, peak state bytes and trigger times. Operator drops can count aggregate keys.
Keep raw measurement output out of `tests/`; the team's recorded runs are under `results/` (exactly-once:
`results/T4/exactly-once/`, watermarks: `results/T4/watermarks/`, 10 s / 30 s / 2 min dropped 400 / 300 / 200 late rows).

The same comparison on Kubernetes, with real executor pods and Kafka partitions, is
`deploy/scaling/stream-load.sh` ([deploy/README.md](../../deploy/README.md), Autoscaling; measured in
`results/T1/`: 26.6k rows/s with 1 executor and 6 partitions to 52.8k rows/s with 4 executors and 12).

### C4 executor and partition comparison

Use a multi-symbol archive directory on the driver. The measured path is replay → Kafka → Spark
Bronze → HDFS. The job creates a separate short-lived topic per run and deletes only topics it
created. It leaves the output under `_dev/c`. The command below runs the 10×, 50× and 100×
matrix with separate executor JVMs on one machine. Keep the same input and offset cap across runs.

```bash
base_args="$PYSPARK_SUBMIT_ARGS"
for workers in 1 2; do
  export PYSPARK_SUBMIT_ARGS="--master local-cluster[$workers,1,1024] --conf spark.executor.memory=768m --conf spark.sql.session.timeZone=UTC $base_args"
  crypto job run stream_load --csv "${ARCHIVE_DIR:?set the archive directory}" --partitions 1 3 --max-offsets-per-trigger 100000
done
export PYSPARK_SUBMIT_ARGS="$base_args"
```

Record sent and persisted rows, actual executor and active partition counts, elapsed seconds,
throughput including drain, and peak lag. If `progress_complete` is false, Spark's recent progress
buffer did not cover the entire run. Use the persisted totals for throughput and treat peak lag
as a lower bound. Do not interpret a missing lag value as zero.
