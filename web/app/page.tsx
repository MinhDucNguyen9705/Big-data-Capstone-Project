"use client";
import Link from "next/link";
import { useState } from "react";
import { TimeBars } from "@/components/TimeBars";
import { CoinLink, Delta, LiveChange, LivePrice, Pace, Placeholder, Segmented, Sparkline } from "@/components/ui";
import { useApi, type Coin, type Overview, type Whales } from "@/lib/api";
import { compact, count } from "@/lib/format";
import { WhaleTable } from "@/components/WhaleTable";
import { useWatchlist } from "@/lib/watchlist";

type SortKey = "market_cap" | "price" | "change_pct" | "quote_volume" | "trades" | "trades_per_min" | "name";
const COLUMNS: [SortKey, string, string][] = [
  ["price", "Price", "num"],
  ["change_pct", "Change", "num"],
  ["quote_volume", "Volume", "num hide-s"],
  ["trades", "Trades", "num hide-s"],
  ["trades_per_min", "Trades/min", "num hide-s"],
  ["market_cap", "Market cap", "num hide-s"],
];

export default function Market() {
  const { data, error } = useApi<Overview>("market/overview", 15000);
  const whales = useApi<Whales>("whales?limit=5", 15000);
  const { list, toggle } = useWatchlist();
  const [query, setQuery] = useState("");
  const [only, setOnly] = useState<"all" | "watch">("all");
  const [sort, setSort] = useState<{ key: SortKey; desc: boolean }>({ key: "market_cap", desc: true });
  if (!data) return <Placeholder error={error} loading>{null}</Placeholder>;

  const compare = (a: Coin, b: Coin) => {
    const x = a[sort.key], y = b[sort.key];
    if (x == null || y == null) return x == null ? (y == null ? 0 : 1) : -1; // unknown values last, either way
    const order = typeof x === "string" ? x.localeCompare(y as string) : x - (y as number);
    return sort.desc ? -order : order;
  };
  const coins = data.coins
    .filter((c) => (only === "all" || list.includes(c.symbol)) && `${c.symbol} ${c.name}`.toLowerCase().includes(query.trim().toLowerCase()))
    .sort(compare);
  const hours = Math.min(24, Math.max(0, ...data.coins.map((c) => c.change_hours ?? 0)));
  const period = hours >= 23.5 ? "24h" : `${hours.toFixed(1)}h`;
  const mood = data.fear_greed.at(-1), before = data.fear_greed.at(-2);
  const moved = data.coins.filter((c) => c.change_pct != null).sort((a, b) => b.change_pct! - a.change_pct!);
  const total = (key: "market_cap" | "quote_volume" | "trades" | "trades_per_min" | "usual_trades_per_min") => data.coins.reduce((s, c) => s + (c[key] ?? 0), 0);

  const header = (key: SortKey, label: string, className = "") => (
    <th key={key} className={className} aria-sort={sort.key === key ? (sort.desc ? "descending" : "ascending") : undefined}>
      <button onClick={() => setSort({ key, desc: sort.key === key ? !sort.desc : key !== "name" })}>
        {label}{sort.key === key ? (sort.desc ? " ↓" : " ↑") : ""}
      </button>
    </th>
  );
  return (
    <>
      <h1>Market</h1>
      {error && <p className="note warn">Showing the last data received: {error}.</p>}
      <section className="tiles" aria-label="Summary">
        <div className="card tile">
          <div className="label">Market cap of {data.coins.length} coins</div>
          <div className="value">{compact(total("market_cap") || null)}</div>
          <div className="sub">CoinGecko</div>
        </div>
        <div className="card tile">
          <div className="label">Volume, {period}</div>
          <div className="value">{compact(total("quote_volume") || null)}</div>
          <div className="sub">{count(total("trades") || null)} trades on Binance</div>
        </div>
        <div className="card tile">
          <div className="label">Trades per minute</div>
          <div className="value">{count(total("trades_per_min"))}</div>
          <div className="sub">Usually {count(total("usual_trades_per_min"))}</div>
        </div>
        {([["Strongest coin", moved[0]], ["Weakest coin", moved.at(-1)]] as const).map(([label, coin]) => (
          <div className="card tile" key={label}>
            <div className="label">{label}, {period}</div>
            <div className="value">{coin ? coin.name : "–"}</div>
            <Delta value={coin?.change_pct} />
          </div>
        ))}
        <div className="card tile">
          <div className="label">Fear &amp; Greed index</div>
          <div className="value">{mood?.value ?? "–"}</div>
          {mood && <div className="meter" role="img" aria-label={`${mood.value} of 100`}><i style={{ width: `${mood.value}%` }} /></div>}
          <div className="sub">{mood?.classification}{mood && before ? `, yesterday ${before.value}` : ""}</div>
        </div>
      </section>
      {data.activity.length > 1 && (
        <div className="two">
          <section className="card">
            <header><h2>Volume</h2><span className="sub">All coins, per 15 minutes, Binance</span></header>
            <TimeBars data={data.activity.map((a) => ({ t: a.t, up: a.q, partial: a.m < 15 }))} step={900} format={compact}
              label="Traded dollar value of all coins per 15 minutes"
              tip={(b) => <>{compact(b.up)}{b.partial && <><br />Incomplete</>}</>} />
          </section>
          <section className="card">
            <header><h2>Trades per minute</h2><span className="sub">All coins, 15-minute averages, Binance</span></header>
            <TimeBars data={data.activity.map((a) => ({ t: a.t, up: a.n / a.m }))} step={900} format={(v) => compact(v, "")}
              label="Trades of all coins per minute, averaged over 15 minutes" tip={(b) => <>{count(b.up)} trades per minute</>} />
          </section>
        </div>
      )}
      <section className="card">
        <header>
          <div className="controls">
            <Segmented label="Coins shown" value={only} onChange={setOnly} options={[["all", "All"], ["watch", `Watchlist (${list.length})`]]} />
            <input type="search" placeholder="Find a coin" aria-label="Find a coin" value={query} onChange={(e) => setQuery(e.target.value)} />
          </div>
          {period !== "24h" && <span className="sub">Only {period} of live data so far, so changes cover {period}, not 24h.</span>}
        </header>
        <div className="scroll">
          <table>
            <thead><tr><th><span className="sub">★</span></th>{header("name", "Coin")}{COLUMNS.map(([k, l, c]) => header(k, l, c))}<th className="hide-s">Last {period}</th></tr></thead>
            <tbody>
              {coins.map((c) => (
                <tr key={c.symbol} className="link">
                  <td style={{ width: 36, padding: 2 }}>
                    <button className="star" aria-pressed={list.includes(c.symbol)} aria-label={`Watch ${c.name}`} onClick={() => toggle(c.symbol)}>
                      {list.includes(c.symbol) ? "★" : "☆"}
                    </button>
                  </td>
                  <td><CoinLink symbol={c.symbol} name={c.name} /></td>
                  <td className="num"><LivePrice symbol={c.symbol} fallback={c.price} /></td>
                  <td className="num"><LiveChange symbol={c.symbol} price={c.price} change={c.change_pct} /></td>
                  <td className="num hide-s">{compact(c.quote_volume)}</td>
                  <td className="num hide-s">{compact(c.trades, "")}</td>
                  <td className="num hide-s"><Pace now={c.trades_per_min} usual={c.usual_trades_per_min} /></td>
                  <td className="num hide-s">{compact(c.market_cap)}</td>
                  <td className="hide-s"><Sparkline values={c.spark} /></td>
                </tr>
              ))}
            </tbody>
          </table>
          {!coins.length && <Placeholder loading={false}>{only === "watch" && !list.length ? "Your watchlist is empty. Use ☆ to add a coin." : "No coin matches."}</Placeholder>}
        </div>
        <p className="sub hide-s" style={{ margin: "20px 0 0" }}>Trades/min covers the last 5 minutes; 2.0× means twice the coin&apos;s average.</p>
      </section>
      <section className="card">
        <header><h2>Largest trades, 24h</h2><Link className="more" href="/whales">All whale trades</Link></header>
        {whales.data?.largest.length ? <WhaleTable trades={whales.data.largest} /> : <Placeholder error={whales.error} loading={!whales.data}>No trade of $100,000 or more yet.</Placeholder>}
      </section>
    </>
  );
}
