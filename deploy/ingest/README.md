# deploy/ingest/

Owner: **B (Ingestion)**, task A3. Runs the live producers and pollers from the `cryptopipe-ingest` image in
namespace `ingest`. `make deploy` calls [install.sh](install.sh) automatically once Kafka is up.

| Workload | Kind | Command | Topic(s) | Schedule |
|---|---|---|---|---|
| `binance-producer` | Deployment (1 replica) | `crypto ingest binance` | `raw.trades`, `raw.klines` | always on |
| `coinbase-producer` | Deployment (1 replica) | `crypto ingest coinbase` | `raw.trades` | always on |
| `coingecko-poller` | CronJob | `crypto ingest coingecko` | `ref.asset_meta` | every 10 min |
| `fear-greed-poller` | CronJob | `crypto ingest fear-greed` | `ref.fear_greed` | daily 00:15 UTC |

Invalid payloads go to `dlq.ingest`. Settings come from ConfigMap `cryptopipe-env`; the symbols are those of
`conf/symbols.yaml` baked into the image.

```bash
bash deploy/ingest/install.sh        # apply, wait for the producers, run one poll of each CronJob, then check
bash deploy/ingest/check.sh          # PASS when both producers sent messages with no delivery errors
kubectl -n ingest logs -f deploy/binance-producer
kubectl -n ingest create job cg-now --from=cronjob/coingecko-poller     # extra poll by hand
```

Metrics: each producer serves Prometheus metrics on `:8000`; the `cryptopipe-ingest` scrape job in
[../monitoring/values.yaml](../monitoring/values.yaml) picks them up through the `prometheus.io/scrape`
annotation, and the **Crypto · Pipeline** dashboard shows messages/s per topic, DLQ rate, delivery errors,
event lag and reconnects.

One replica per producer on purpose: a second copy would send every trade twice. Silver dedupes on
`(exchange, symbol, trade_id)`, but the stream would still carry duplicates.
