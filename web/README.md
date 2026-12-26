# Web app

Next.js, exported as static pages and served by nginx, which also proxies `/api` to the web API
([deploy/api](../deploy/api/README.md)). There is no Node server in the cluster and no login; the watchlist and the theme
stay in the browser.

| Page | Shows |
|---|---|
| `/` | Live prices, change, volume, trades per minute, market cap, Fear & Greed, watchlist, the largest trades of the day |
| `/whales` | Single trades of $100,000 or more: bought and sold per hour and per coin, largest and newest |
| `/coin/BTC-USDT` | Candles from 1m to 1d with live updates and full history, volume, trades, SMA, EMA, Bollinger, RSI, whale trades, alerts, the model's next-hour chance |
| `/analytics` | Correlations, the Coinbase–Binance spread, clusters |
| `/network` | The GraphFrames results of the nightly graph job: the market graph sized by PageRank, the triangles found by motif finding with their trades and fees, the best triangle per hour before and after fees, and the correlation network with a threshold slider (groups recomputed in the browser, next to the nightly connected components) |
| `/signals` | Alerts, top movers, predictions next to the accuracy of a simple guess |

## Develop

```bash
kubectl -n serving port-forward svc/crypto-api 8010:8000 &
npm ci
API_ORIGIN=http://localhost:8010 npm run dev      # http://localhost:3100, /api goes to API_ORIGIN
npm test && npm run build                         # unit tests, then the static export in out/
```

## Deploy

```bash
deploy/scripts/build-images.sh && bash deploy/web/install.sh
kubectl -n serving port-forward svc/crypto-web 8088:8080      # http://localhost:8088
```

A new coin goes into `conf/symbols.yaml` and `lib/symbols.ts`; a test fails when the two differ.
