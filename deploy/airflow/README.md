# deploy/airflow/

Airflow 3.2.2 (chart 1.22.0) in namespace `airflow`: the scheduler and orchestrator of every **batch** job. The four
streams are not here: they run all the time and the spark-operator already restarts them.

```bash
make build-images                         # cryptopipe-airflow = Airflow + the DAGs of dags/
bash deploy/airflow/install.sh            # also part of `make deploy WITH_JOBS=1` (WITH_AIRFLOW=0 leaves it out)
kubectl -n airflow port-forward svc/airflow-api-server 8081:8080      # http://localhost:8081, user admin
kubectl -n airflow get secret airflow-secrets -o go-template='{{index .data "admin-password" | base64decode}}'
```

| DAG | Schedule (UTC) | Steps |
|---|---|---|
| `silver_hourly` | every hour at :20 | silver of today and yesterday, then the quality checks |
| `gold_nightly` | 00:30 | silver, checks, gold, then statistics, ML and graph |
| `iceberg_maintenance` | 03:00 | merge small files, expire snapshots (Sundays: orphan files too) |
| `backfill` | by hand | per chunk: download, bronze, silver, checks; then gold once |

## Backfill

UI: `backfill` → Trigger, choose `kind`, `start`, `end`. Or:

```bash
kubectl -n airflow exec sts/airflow-scheduler -c scheduler -- airflow dags trigger backfill \
  --conf '{"kind": "trades", "start": "2025-09-01", "end": "2025-09-30"}'
```

Trades are split into chunks of 3 days, klines into 6 months. Every step replaces whole days, so repeating a chunk or
the whole run never duplicates rows. After a failure, clear only the failed task.

## How a DAG runs a Spark job

`CryptoSparkOperator` ([dags/cryptodag/spark.py](dags/cryptodag/spark.py)) reads the job's `ScheduledSparkApplication`
(`deploy/spark/batch-*.yaml`) from the cluster and submits a copy of its template, like `make batch-run`. Memory,
volumes and credentials therefore stay in one place. `install.sh` **suspends** those schedules so no job runs twice.

* Pool `spark_heavy` (1 slot, `SPARK_HEAVY_SLOTS=2` for a bigger cluster): one heavy job at a time. The hourly job goes
  before the nightly ones, and both before a backfill.
* The checks ([dags/cryptodag/checks.py](dags/cryptodag/checks.py)) are SQL through Trino. A failed check stops the DAG.
* Each DAG pushes its outcome to the Pushgateway; Prometheus raises `CryptoDagFailed`.
* A changed DAG needs a new image: `make build-images`, then `install.sh`.

## Back to the old schedules

`bash deploy/airflow/install.sh --off` pauses the DAGs and lets the spark-operator run the schedules again.
