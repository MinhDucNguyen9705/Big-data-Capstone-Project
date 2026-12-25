"use client";
import { useRouter } from "next/navigation";
import { useState } from "react";
import { useApi, INTERVALS, type Alert, type Exchange, type Interval, type Overview, type Prediction } from "@/lib/api";
import { compact, price } from "@/lib/format";
import { useTick } from "@/lib/live";
import { BINANCE_ONLY, SYMBOLS, base } from "@/lib/symbols";
import { AlertTable } from "./AlertTable";
import { CandleChart, OVERLAYS, type Overlay } from "./CandleChart";
import { LiveChange, LivePrice, Placeholder, Segmented } from "./ui";

export function CoinView({ symbol }: { symbol: string }) {
  const router = useRouter();
  const [interval, setInterval] = useState<Interval>("1h");
  const [exchange, setExchange] = useState<Exchange>("binance");
  const [overlays, setOverlays] = useState<Overlay[]>(["sma20", "rsi"]);
  const { data } = useApi<Overview>("market/overview", 15000);
  const alerts = useApi<Alert[]>(`signals/alerts?symbol=${symbol}&limit=10`, 15000);
  const { data: predictions } = useApi<Prediction[]>("signals/predictions");
  const coinbase = useTick(symbol, "coinbase");
  const coin = data?.coins.find((c) => c.symbol === symbol);
  const prediction = predictions?.find((p) => p.symbol === symbol);
  const useful = prediction?.accuracy != null && prediction.baseline != null && prediction.accuracy > prediction.baseline;
  const stats: [string, string][] = [
    ["High", price(coin?.high)],
    ["Low", price(coin?.low)],
    ["Volume", compact(coin?.quote_volume)],
    ["Market cap", compact(coin?.market_cap)],
    ...(BINANCE_ONLY.has(symbol) ? [] : [["Coinbase", price(coinbase?.price)] as [string, string]]),
  ];
  return (
    <>
      <section className="head">
        <div>
          <h1>{coin?.name ?? base(symbol)} <span className="sub">{symbol}</span></h1>
          <span className="hero"><LivePrice symbol={symbol} fallback={coin?.price} /></span>{" "}
          <LiveChange symbol={symbol} price={coin?.price ?? null} change={coin?.change_pct ?? null} />
          <span className="sub"> {coin?.change_hours != null && (coin.change_hours >= 23.5 ? "24h" : `last ${coin.change_hours}h`)}</span>
        </div>
        <div className="stats">{stats.map(([label, value]) => <div key={label}><span>{label}</span>{value}</div>)}</div>
      </section>
      <section className="card">
        <header>
          <div className="controls">
            <select aria-label="Coin" value={symbol} onChange={(e) => router.push(`/coin/${e.target.value}`)}>
              {SYMBOLS.map((s) => <option key={s}>{s}</option>)}
            </select>
            <Segmented label="Interval" value={interval} onChange={setInterval} options={INTERVALS.map((i) => [i, i] as const)} />
            {!BINANCE_ONLY.has(symbol) && (
              <Segmented label="Exchange" value={exchange} onChange={setExchange} options={[["binance", "Binance"], ["coinbase", "Coinbase"]]} />
            )}
          </div>
          <div className="controls">
            {OVERLAYS.map(({ id, label, color }) => (
              <button key={id} type="button" className="chip" aria-pressed={overlays.includes(id)}
                onClick={() => setOverlays((o) => (o.includes(id) ? o.filter((x) => x !== id) : [...o, id]))}>
                <i className="key" style={{ borderColor: `var(${color})` }} />{label}
              </button>
            ))}
          </div>
        </header>
        <CandleChart symbol={symbol} interval={interval} exchange={exchange} overlays={overlays} />
      </section>
      <div className="two">
        <section className="card">
          <header><h2>Alerts today and yesterday</h2></header>
          {alerts.data?.length ? <AlertTable alerts={alerts.data} hideCoin /> : <Placeholder error={alerts.error} loading={!alerts.data}>No alerts for {base(symbol)}.</Placeholder>}
        </section>
        <section className="card">
          <header><h2>Next-hour model</h2></header>
          {prediction ? (
            <>
              <p>The model gives {base(symbol)} a <b>{(100 * prediction.prob_up).toFixed(0)}%</b> chance of closing higher in the hour of {new Date(prediction.ts).toLocaleString("en-GB", { timeZone: "UTC" })} UTC.</p>
              {prediction.accuracy != null && (
                <p className={`note ${useful ? "" : "warn"}`}>
                  It was right in {(100 * prediction.accuracy).toFixed(1)}% of {prediction.n_known.toLocaleString("en-US")} past hours.
                  Always guessing the more common direction scores {(100 * prediction.baseline!).toFixed(1)}%
                  {useful ? "." : ", so this model has no useful edge."}
                </p>
              )}
            </>
          ) : <Placeholder loading={!predictions}>No prediction yet: the nightly ML job has not published one.</Placeholder>}
        </section>
      </div>
    </>
  );
}
