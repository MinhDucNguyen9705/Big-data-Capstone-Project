"use client";
import { useState } from "react";
import { useApi, type Clusters, type Correlations, type Spread } from "@/lib/api";
import { BINANCE_ONLY, SYMBOLS, base } from "@/lib/symbols";
import { Scatter } from "./Scatter";
import { SpreadChart } from "./SpreadChart";
import { Placeholder, Segmented } from "./ui";

export function AnalyticsView() {
  const correlations = useApi<Correlations>("analytics/correlations");
  const clusters = useApi<Clusters>("analytics/clusters");
  const [symbol, setSymbol] = useState("BTC-USDT");
  const [days, setDays] = useState<"1" | "7">("1");
  const spread = useApi<Spread>(`analytics/spread/${symbol}?days=${days}`);
  const points = (spread.data ?? spread.stale)?.points ?? [];
  return (
    <>
      <div>
        <h1>Analytics</h1>
        <span className="sub">Computed every night from the full history.</span>
      </div>
      <section className="card">
        <header>
          <h2>Which coins move together</h2>
          <span className="sub">Correlation of hourly returns over 30 days{correlations.data?.date && ` to ${correlations.data.date}`}. 1 = always the same way, 0 = unrelated.</span>
        </header>
        {correlations.data?.pairs.length ? <Heatmap data={correlations.data} /> : <Placeholder error={correlations.error} loading={!correlations.data}>Not computed yet: the nightly statistics job has not run.</Placeholder>}
      </section>
      <div className="two">
        <section className="card">
          <header>
            <h2>Coinbase price against Binance</h2>
            <div className="controls">
              <select aria-label="Coin" value={symbol} onChange={(e) => setSymbol(e.target.value)}>
                {SYMBOLS.filter((s) => !BINANCE_ONLY.has(s)).map((s) => <option key={s}>{s}</option>)}
              </select>
              <Segmented label="Range" value={days} onChange={setDays} options={[["1", "1 day"], ["7", "7 days"]]} />
            </div>
          </header>
          {points.length ? (
            <div className={spread.data ? "" : "dim"}><SpreadChart points={points} /></div>
          ) : <Placeholder error={spread.error} loading={!spread.data}>No minutes with trades on both exchanges yet.</Placeholder>}
          <p className="sub">In basis points (1 bp = 0.01%), 5-minute averages. Above 0, Coinbase is more expensive. Coinbase quotes USD and Binance USDT, so the USDT rate is part of the difference: this is not an arbitrage profit.</p>
        </section>
        <section className="card">
          <header>
            <h2>Coins that behave alike</h2>
            <span className="sub">K-means clusters{clusters.data?.date && `, ${clusters.data.date}`}</span>
          </header>
          {clusters.data?.coins.length ? <Scatter coins={clusters.data.coins} /> : <Placeholder error={clusters.error} loading={!clusters.data}>Not computed yet: the nightly ML job has not run.</Placeholder>}
        </section>
      </div>
    </>
  );
}

function Heatmap({ data }: { data: Correlations }) {
  const symbols = SYMBOLS.filter((s) => data.pairs.some((p) => p.symbol_a === s || p.symbol_b === s));
  const pair = (a: string, b: string) => data.pairs.find((p) => (p.symbol_a === a && p.symbol_b === b) || (p.symbol_a === b && p.symbol_b === a));
  // Blue = together, red = opposite, gray = unrelated; the arms fade into the neutral midpoint.
  const fill = (v: number) => `color-mix(in oklab, rgb(var(${v < 0 ? "--neg" : "--pos"})) ${Math.round(Math.abs(v) ** 1.6 * 70)}%, var(--neutral))`;
  return (
    <div className="scroll">
      <table className="heat">
        <thead><tr><td />{symbols.map((s) => <th key={s} scope="col">{base(s)}</th>)}</tr></thead>
        <tbody>
          {symbols.map((a) => (
            <tr key={a}>
              <th scope="row">{base(a)}</th>
              {symbols.map((b) => {
                const p = pair(a, b);
                if (a === b) return <td key={b} style={{ color: "var(--ink-2)" }}>·</td>;
                return <td key={b} title={p && `${base(a)} and ${base(b)}: ${p.corr.toFixed(3)}, from ${p.n_obs} hours`} style={p && { background: fill(p.corr) }}>{p ? p.corr.toFixed(2) : "–"}</td>;
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
