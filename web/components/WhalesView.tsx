"use client";
import { useState } from "react";
import { useApi, type Whales } from "@/lib/api";
import { compact, count, signedUsd } from "@/lib/format";
import { SYMBOLS, base } from "@/lib/symbols";
import { TimeBars } from "./TimeBars";
import { WhaleGap, WhaleTable } from "./WhaleTable";
import { CoinLink, Placeholder, Segmented } from "./ui";

const HOURS = [["1", "1 hour"], ["24", "24 hours"], ["168", "7 days"]] as const;
const SIZES = [["100000", "$100K+"], ["500000", "$500K+"], ["1000000", "$1M+"]] as const;

export function WhalesView() {
  const [hours, setHours] = useState<(typeof HOURS)[number][0]>("24");
  const [size, setSize] = useState<(typeof SIZES)[number][0]>("100000");
  const [symbol, setSymbol] = useState("");
  const [order, setOrder] = useState<"largest" | "newest">("largest");
  const fresh = useApi<Whales>(`whales?hours=${hours}&min_usd=${size}${symbol && `&symbol=${symbol}`}`, 10000);
  const data = fresh.data ?? fresh.stale;
  const sum = (key: "buy_usd" | "sell_usd" | "buys" | "sells") => data?.by_symbol.reduce((s, c) => s + c[key], 0) ?? 0;
  const bought = sum("buy_usd"), sold = sum("sell_usd"), biggest = data?.largest[0];
  return (
    <>
      <div>
        <h1>Whales</h1>
        <span className="sub">Single trades of $100,000 or more on Binance and Coinbase. These are exchange trades, not transfers between wallets.</span>
      </div>
      <div className="controls">
        <Segmented label="Period" value={hours} onChange={setHours} options={HOURS} />
        <Segmented label="Smallest size" value={size} onChange={setSize} options={SIZES} />
        <select aria-label="Coin" value={symbol} onChange={(e) => setSymbol(e.target.value)}>
          <option value="">All coins</option>
          {SYMBOLS.map((s) => <option key={s}>{s}</option>)}
        </select>
      </div>
      {!data ? <Placeholder error={fresh.error} loading>{null}</Placeholder> : (
        <>
          {fresh.data && fresh.error && <p className="note warn">Showing the last data received: {fresh.error}.</p>}
          {!fresh.data && fresh.error && <p className="note warn" role="alert">Could not load this selection: {fresh.error}.</p>}
          <WhaleGap data={data} />
          <div className={fresh.data ? "" : "dim"} style={{ display: "grid", gap: 16 }}>
            <section className="tiles" aria-label="Summary">
              {([
                ["Bought", compact(bought), `${count(sum("buys"))} trades`],
                ["Sold", compact(sold), `${count(sum("sells"))} trades`],
                ["Bought minus sold", signedUsd(bought - sold), bought > sold ? "Whales bought more" : bought < sold ? "Whales sold more" : "Even"],
                ["Largest trade", biggest ? compact(biggest.usd) : "–", biggest ? `${base(biggest.symbol)} ${biggest.side}` : "None in this period"],
              ] as const).map(([label, value, sub]) => (
                <div className="card tile" key={label}><div className="label">{label}</div><div className="value">{value}</div><div className="sub">{sub}</div></div>
              ))}
            </section>
            {data.by_hour.length > 0 && (
              <section className="card">
                <header>
                  <h2>Bought and sold per hour</h2>
                  <div className="legend" style={{ margin: 0 }}>
                    <span><i className="box" style={{ background: "var(--up)" }} />Bought, above the line</span>
                    <span><i className="box" style={{ background: "var(--down)" }} />Sold, below</span>
                  </div>
                </header>
                <TimeBars data={data.by_hour.map((h) => ({ t: h.t, up: h.buy_usd, down: h.sell_usd }))} step={3600} format={compact}
                  colors={["var(--up)", "var(--down)"]} label="Dollar value of whale buys and sells per hour"
                  tip={(b) => <>Bought {compact(b.up)}<br />Sold {compact(b.down)}<br />Net {signedUsd(b.up - (b.down ?? 0))}</>} />
              </section>
            )}
            <div className="two">
              <section className="card">
                <header>
                  <h2>Trades</h2>
                  <Segmented label="Order" value={order} onChange={setOrder} options={[["largest", "Largest"], ["newest", "Newest"]]} />
                </header>
                {data[order].length ? <WhaleTable trades={data[order]} /> : <Placeholder loading={false}>No trade of this size in this period.</Placeholder>}
              </section>
              <section className="card">
                <header><h2>By coin</h2></header>
                {data.by_symbol.length ? (
                  <div className="scroll">
                    <table>
                      <thead><tr><th>Coin</th><th className="num hide-s">Trades</th><th className="num">Bought</th><th className="num">Sold</th><th className="num">Net</th></tr></thead>
                      <tbody>
                        {data.by_symbol.map((c) => {
                          const net = c.buy_usd - c.sell_usd;
                          return (
                            <tr key={c.symbol}>
                              <td><CoinLink symbol={c.symbol} /></td>
                              <td className="num hide-s">{count(c.buys + c.sells)}</td>
                              <td className="num">{compact(c.buy_usd)}</td>
                              <td className="num">{compact(c.sell_usd)}</td>
                              <td className="num"><span className={`delta ${net > 0 ? "up" : net < 0 ? "down" : ""}`}>{signedUsd(net)}</span></td>
                            </tr>
                          );
                        })}
                      </tbody>
                    </table>
                  </div>
                ) : <Placeholder loading={false}>Nothing to compare.</Placeholder>}
              </section>
            </div>
          </div>
        </>
      )}
    </>
  );
}
