# Web API, Redis and live prices

Namespace `serving`. Code: `src/cryptopipe/api/`, image `docker/api/`, no Spark and no JVM.

| Workload | Does | If it is down |
|---|---|---|
| `crypto-api` | REST and the WebSocket `/api/live` (FastAPI) | The web app shows "Offline" and keeps its last data |
| `price-publisher` | Reads `raw.trades` from Kafka, publishes the latest prices to Redis | The API sends prices from Cassandra every few seconds, marked `poll`; the app shows "Delayed" |
| `redis` | Response cache and price pub/sub. 256 MB, no persistence: nothing in it is a source of truth | Every endpoint still answers, only slower |

Live data comes from Cassandra, history from the Iceberg gold tables through Trino.

```bash
deploy/scripts/build-images.sh        # builds and loads cryptopipe-api
bash deploy/api/install.sh            # idempotent; also run by deploy-all.sh (WITH_WEB=0 skips it)
kubectl -n serving port-forward svc/crypto-api 8000    # then http://localhost:8000/api/docs
```

`GET /api/health` reports each source (Cassandra, Trino, Redis, reference data) and `GET /api/health/live` only the
process; the probes use the second, so a lost Trino does not restart the API.

Cassandra keeps only recent candles. If the lake stops before that window starts, the chart has a gap: run the
`backfill` DAG for the missing days ([deploy/airflow](../airflow/README.md)).
