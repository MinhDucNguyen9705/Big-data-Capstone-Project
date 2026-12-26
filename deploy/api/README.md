# Web API, Redis and live prices

Namespace `serving`. Code: `src/cryptopipe/api/`, image `docker/api/`, no Spark and no JVM.

| Workload | Does | If it is down |
|---|---|---|
| `crypto-api` | REST and the WebSocket `/api/live` (FastAPI) | The web app shows "Offline" and keeps its last data |
| `price-publisher` | Reads `raw.trades` from Kafka, publishes the latest prices to Redis and keeps the newest whale trades there | The API sends prices from Cassandra every few seconds, marked `poll`; the app shows "Delayed". Whale trades stop at the last hourly silver run |
| `redis` | Response cache and price pub/sub. 256 MB, no persistence: nothing in it is a source of truth | Every endpoint still answers, only slower |

Live data comes from Cassandra, history from the Iceberg gold tables through Trino.

`GET /api/whales` lists single exchange trades of $100,000 or more (`WHALE_NOTIONAL_USD`), not transfers between
wallets. A large order filled as many small trades is not recognised as one. Older trades come from `silver.trades`,
newer ones from a Redis list of the last 5,000 that starts empty whenever `price-publisher` restarts. The response's
`gap` gives any period neither source covers; the next hourly silver run fills it.

`GET /api/analytics/network` returns the GraphFrames tables of `batch_graph` for the Network page: the newest
`gold.graph_pagerank` with the market graph's edges rebuilt from each coin's degree (X/USDT on Binance, X/USD on
Coinbase, the USD-USDT peg), the newest `gold.graph_components`, and from `gold.arbitrage_cycles` the best minute of
each triangle on the newest day plus the best triangle per hour over 3 days. Cached 10 minutes.

```bash
deploy/scripts/build-images.sh        # builds and loads cryptopipe-api
bash deploy/api/install.sh            # idempotent; also run by deploy-all.sh (WITH_WEB=0 skips it)
kubectl -n serving port-forward svc/crypto-api 8000    # then http://localhost:8000/api/docs
```

`GET /api/health` reports each source (Cassandra, Trino, Redis, reference data) and `GET /api/health/live` only the
process; the probes use the second, so a lost Trino does not restart the API.

Cassandra keeps only recent candles. If the lake stops before that window starts, the chart has a gap: run the
`backfill` DAG for the missing days ([deploy/airflow](../airflow/README.md)).
