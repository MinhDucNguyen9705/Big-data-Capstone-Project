"use client";
import { useState } from "react";
import { useApi, type Correlations, type Network } from "@/lib/api";
import { count, signed, utc } from "@/lib/format";
import { legs, parsePath } from "@/lib/graph";
import { CorrelationGraph } from "./CorrelationGraph";
import { CycleChart } from "./CycleChart";
import { MarketGraph } from "./MarketGraph";
import { Placeholder } from "./ui";

export function NetworkView() {
  const network = useApi<Network>("analytics/network");
  const correlations = useApi<Correlations>("analytics/correlations");
  const [hover, setHover] = useState<string | null>(null);
  const [pinned, setPinned] = useState<string | null>(null);
  const [threshold, setThreshold] = useState<number | null>(null);
  const data = network.data;
  const paths = data?.cycles.paths ?? [];
  const best = paths[0];
  const path = hover ?? pinned ?? best?.path ?? null;
  const shownPath = paths.find((p) => p.path === path);
  const profitable = paths.filter((p) => p.net_bps > 0).length;
  const bestNet = paths.length ? Math.max(...paths.map((p) => p.net_bps)) : null;
  const central = data?.assets[0];
  const nightly = data?.components;
  return (
    <>
      <div>
        <h1>Network</h1>
        <span className="sub">
          Graph analytics with GraphFrames, computed every night on the gold tables{data?.date && ` (latest: ${data.date})`}.
        </span>
      </div>
      <div className="tiles">
        <Tile label="Triangles checked" value={data ? count(data.cycles.checked) : "–"} note={data?.cycles.date ? `every minute of ${data.cycles.date}` : "motif finding"} />
        <Tile label="Best before fees" value={best ? `${signed(best.gross_bps, 1)} bps` : "–"} note={best ? parsePath(best.path).join(" → ") : ""} />
        <Tile label="Best after fees" value={bestNet == null ? "–" : `${signed(bestNet, 1)} bps`} tone={bestNet != null && bestNet < 0 ? "down" : "up"} note={`${profitable} of ${paths.length} triangles profitable`} />
        <Tile label="Most central asset" value={central ? central.asset : "–"} note={central ? `PageRank ${central.pagerank.toFixed(2)}, ${central.in_degree} pairs` : ""} />
      </div>
      <div className="two network">
        <section className="card">
          <header>
            <h2>How money can move between the exchanges</h2>
            <span className="sub">Hover an asset or a triangle</span>
          </header>
          {data?.assets.length ? <MarketGraph data={data} path={path} /> : <Placeholder error={network.error} loading={!data}>Not computed yet: the nightly graph job has not run.</Placeholder>}
          {shownPath && <Steps cycle={shownPath} />}
        </section>
        <section className="card">
          <header>
            <h2>Triangles found</h2>
            <span className="sub">Start and end in USDT{data?.cycles.date && `, ${data.cycles.date}`}</span>
          </header>
          {paths.length ? (
            <div className="scroll tall">
              <table>
                <thead><tr><th>Trades</th><th className="num">Minutes</th><th className="num">Before fees</th><th className="num">After fees</th></tr></thead>
                <tbody onPointerLeave={() => setHover(null)}>
                  {paths.map((p) => (
                    <tr key={p.path} className={`link${path === p.path ? " on" : ""}`} tabIndex={0} aria-pressed={pinned === p.path}
                      onPointerEnter={() => setHover(p.path)} onFocus={() => setHover(p.path)} onBlur={() => setHover(null)}
                      onClick={() => setPinned(pinned === p.path ? null : p.path)}
                      onKeyDown={(e) => (e.key === "Enter" || e.key === " ") && (e.preventDefault(), setPinned(pinned === p.path ? null : p.path))}
                      title={`Best at ${utc(p.ts)}`}>
                      <td><Path path={p.path} /></td>
                      <td className="num">{count(p.n)}</td>
                      <td className="num">{signed(p.gross_bps, 1)}</td>
                      <td className="num"><span className={`delta ${p.net_bps < 0 ? "down" : "up"}`}>{signed(p.net_bps, 1)}</span></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : <Placeholder error={network.error} loading={!data}>No triangle yet: it needs minutes with prices on both exchanges.</Placeholder>}
          <p className="sub">
            Each trade is a step on the graph. Returns are in basis points (1 bp = 0.01%), at the best minute of the day.
            Fees per triangle: 10 bps on Binance, 60 on Coinbase, 1 for USD ↔ USDT.
          </p>
        </section>
      </div>
      <section className="card">
        <header>
          <h2>Best triangle per hour</h2>
          <span className="sub">Last 3 days. The gap between the lines is what the fees take.</span>
        </header>
        {data?.cycles.hours.length ? <CycleChart hours={data.cycles.hours} /> : <Placeholder error={network.error} loading={!data}>No hours yet.</Placeholder>}
      </section>
      <section className="card">
        <header>
          <h2>Coins that move together, as a network</h2>
          <span className="sub">
            Correlation of hourly returns over 30 days{correlations.data?.date && ` to ${correlations.data.date}`}. Move the threshold to see the groups split.
          </span>
        </header>
        {correlations.data?.pairs.length ? (
          <CorrelationGraph data={correlations.data} threshold={threshold ?? nightly?.threshold ?? 0.8} onThreshold={setThreshold}
            nightly={nightly && { threshold: nightly.threshold, groups: nightly.groups.length, date: nightly.date }} />
        ) : <Placeholder error={correlations.error} loading={!correlations.data}>Not computed yet: the nightly statistics job has not run.</Placeholder>}
      </section>
    </>
  );
}

function Tile({ label, value, note, tone }: { label: string; value: string; note?: string; tone?: "up" | "down" }) {
  return (
    <div className="card tile">
      <div className="label">{label}</div>
      <div className={`value${tone ? ` delta ${tone}` : ""}`}>{value}</div>
      {note && <div className="sub">{note}</div>}
    </div>
  );
}

function Path({ path }: { path: string }) {
  const steps = parsePath(path);
  return (
    <span className="path" aria-label={steps.join(" to ")}>
      {steps.map((s, i) => <span key={i}>{i > 0 && <i aria-hidden="true">→</i>}<b className={s === "USD" || s === "USDT" ? "quote" : ""}>{s}</b></span>)}
    </span>
  );
}

// Taker fees of batch_graph (cryptopipe.graph.market.Fees), in basis points.
const QUOTE: Record<string, { exchange: string; fee: number }> = {
  USDT: { exchange: "Binance", fee: 10 },
  USD: { exchange: "Coinbase", fee: 60 },
};
const PEG_FEE = 1;

/** The trades of one triangle in words, with the fee of each, then what is left. */
function Steps({ cycle }: { cycle: Network["cycles"]["paths"][number] }) {
  const trades = legs(cycle.path).map(([from, to]) => {
    if (QUOTE[from] && QUOTE[to]) return { text: <>Swap {from} for {to} at 1 = 1</>, where: "peg", fee: PEG_FEE };
    if (QUOTE[from]) return { text: <>Buy <b>{to}</b> with {from}</>, where: QUOTE[from]!.exchange, fee: QUOTE[from]!.fee };
    return { text: <>Sell <b>{from}</b> for {to}</>, where: QUOTE[to]?.exchange ?? "", fee: QUOTE[to]?.fee ?? 0 };
  });
  const fees = trades.reduce((sum, t) => sum + t.fee, 0);
  return (
    <ol className="steps" aria-label="Trades of the highlighted triangle">
      {trades.map((t, i) => (
        <li key={i}><span className="n">{i + 1}</span><span>{t.text}{t.where !== "peg" && <> on {t.where}</>}</span><span className="fee">fee {t.fee} bp{t.fee === 1 ? "" : "s"}</span></li>
      ))}
      <li className="total">
        <span>Before fees <b>{signed(cycle.gross_bps, 1)}</b></span>
        <span>Fees <b>−{fees}</b></span>
        <span>After fees <b className={`delta ${cycle.net_bps < 0 ? "down" : "up"}`}>{signed(cycle.net_bps, 1)} bps</b></span>
      </li>
    </ol>
  );
}

