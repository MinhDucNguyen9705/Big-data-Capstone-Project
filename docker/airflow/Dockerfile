# Airflow with the project's DAGs baked in, so DAG code and image version always match (deploy/airflow).
# Build context = repo root (deploy/scripts/build-images.sh).
FROM apache/airflow:3.2.2-python3.12

RUN pip install --no-cache-dir "trino==0.337.0" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.12.txt"

COPY --chown=airflow:root deploy/airflow/dags /opt/airflow/dags
# The backfill DAG runs this Job's pod: one definition for manual and orchestrated downloads.
COPY --chown=airflow:root deploy/spark/backfill/archive-download-job.yaml /opt/airflow/specs/

# A DAG that does not import must fail the build, not the scheduler.
RUN python -c "import sys; sys.path.insert(0, '/opt/airflow/dags'); import crypto_batch, crypto_backfill, crypto_maintenance"
