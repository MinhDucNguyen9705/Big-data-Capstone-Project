"use client";
import { useState } from "react";
import type { Network } from "@/lib/api";
import { legs, pairKey } from "@/lib/graph";
import { signed } from "@/lib/format";
import { SYMBOLS, base } from "@/lib/symbols";

const W = 640, H = 470, LX = 96, RX = W - 96, CX = W / 2, TOP = 32, BOTTOM = H - 118;
const HUBS: Record<string, { x: number; exchange: string; color: string }> = {
  USDT: { x: LX, exchange: "Binance", color: "var(--s1)" },
  USD: { x: RX, exchange: "Coinbase", color: "var(--s2)" },
};
const COLOR = { binance: "var(--s1)", coinbase: "var(--s2)", peg: "var(--ink-2)" } as const;
type Point = { x: number; y: number };

/** Quadratic curve from a to b. Pairs fan out from the exchange's quote asset; the peg arcs below the coins. */
function curve(a: Point & { id: string }, b: Point & { id: string }) {
  const hubs = [a, b].filter((p) => p.id in HUBS);
  const control = hubs.length === 2
    ? { x: CX, y: H + 110 }
    : { x: (a.x + b.x) / 2, y: (hubs[0] === a ? b : a).y };
  const mid = { x: 0.25 * a.x + 0.5 * control.x + 0.25 * b.x, y: 0.25 * a.y + 0.5 * control.y + 0.25 * b.y };
  return { d: `M${a.x},${a.y} Q${control.x},${control.y} ${b.x},${b.y}`, mid };
}

/**
 * The market graph of batch_graph: assets as vertices, trading pairs as edges (X/USDT on Binance, X/USD on Coinbase,
 * and the USD = USDT peg). Circle size is the asset's PageRank. `path` (a triangle such as USDT>USD>AVAX>USDT) is
 * drawn as numbered, moving trades in the order they are made.
 */
export function MarketGraph({ data, path }: { data: Network; path: string | null }) {
  const [active, setActive] = useState<string | null>(null);
  const coins = data.assets
    .filter((a) => !(a.asset in HUBS))
    .sort((a, b) => order(a.asset) - order(b.asset));
  const hubY = (TOP + BOTTOM) / 2;
  const step = coins.length > 1 ? (BOTTOM - TOP) / (coins.length - 1) : 0;
  const pos = new Map<string, Point & { id: string }>([
    ...Object.entries(HUBS).map(([id, h]) => [id, { id, x: h.x, y: hubY }] as const),
    ...coins.map((c, i) => [c.asset, { id: c.asset, x: CX, y: coins.length > 1 ? TOP + i * step : hubY }] as const),
  ]);
  const maxRank = Math.max(...data.assets.map((a) => a.pagerank), 1e-9);
  const radius = (pr: number) => 13 + 13 * Math.sqrt(pr / maxRank);
  const trades = (path ? legs(path) : []).filter(([a, b]) => pos.has(a) && pos.has(b)); // a coin may lack a PageRank row
  const inPath = new Set(trades.map(([a, b]) => pairKey(a, b)));
  const lit = (e: Network["edges"][number]) =>
    active ? e.src === active || e.dst === active : path ? inPath.has(pairKey(e.src, e.dst)) : true;
  const anything = Boolean(active || path);
  const rank = [...data.assets].sort((a, b) => b.pagerank - a.pagerank);
  const shown = active ? data.assets.find((a) => a.asset === active) : undefined;
  const at = shown && pos.get(shown.asset);
  const best = shown && data.cycles.paths.find((p) => p.path.split(">").includes(shown.asset));
  const exchangeOf = (a: string, b: string) => data.edges.find((e) => pairKey(e.src, e.dst) === pairKey(a, b))?.exchange ?? "peg";
  return (
    <div className="chart">
      <div className="legend">
        <span><i className="key" style={{ borderColor: COLOR.binance }} />Binance pair (in USDT)</span>
        <span><i className="key" style={{ borderColor: COLOR.coinbase }} />Coinbase pair (in USD)</span>
        <span><i className="key dashed" style={{ borderColor: COLOR.peg }} />USD = USDT peg</span>
        <span>Circle size: PageRank</span>
      </div>
      <svg className="net" viewBox={`0 0 ${W} ${H}`} width="100%" role="group" aria-label="Market graph: coins between the Binance and Coinbase quote currencies">
        {data.edges.map((e) => {
          const c = curve(pos.get(e.src)!, pos.get(e.dst)!);
          return (
            <path key={`${e.src}-${e.dst}`} d={c.d} fill="none" stroke={COLOR[e.exchange]}
              strokeWidth={anything && lit(e) ? 3 : 2} strokeDasharray={e.exchange === "peg" ? "5 5" : undefined}
              className="edge" opacity={anything ? (lit(e) ? 1 : 0.12) : 0.5} />
          );
        })}
        <text className="tick" x={CX} y={H - 18} textAnchor="middle">1 USD = 1 USDT (peg)</text>
        {!active && trades.map(([a, b], i) => {
          const c = curve(pos.get(a)!, pos.get(b)!);
          return (
            <g key={`${a}>${b}`}>
              <path d={c.d} fill="none" stroke={COLOR[exchangeOf(a, b)]} strokeWidth="3" className="flow" />
              <circle cx={c.mid.x} cy={c.mid.y} r="9" className="badge" />
              <text x={c.mid.x} y={c.mid.y + 4} textAnchor="middle" className="badge-n">{i + 1}</text>
            </g>
          );
        })}
        {data.assets.map((a) => {
          const p = pos.get(a.asset)!, hub = HUBS[a.asset], r = radius(a.pagerank);
          const on = active === a.asset || (!active && trades.some(([x, y]) => x === a.asset || y === a.asset));
          return (
            <g key={a.asset} className={`node${hub ? " hub" : ""}`} tabIndex={0} role="img"
              aria-label={`${a.asset}: PageRank ${a.pagerank.toFixed(3)}, ${a.in_degree} trading pairs`}
              onPointerEnter={() => setActive(a.asset)} onPointerLeave={() => setActive(null)}
              onFocus={() => setActive(a.asset)} onBlur={() => setActive(null)}>
              <circle cx={p.x} cy={p.y} r={r + 8} fill="transparent" />
              <circle cx={p.x} cy={p.y} r={r}
                fill={hub ? `color-mix(in oklab, ${hub.color} 16%, var(--surface))` : "var(--surface)"}
                stroke={hub ? hub.color : on ? "var(--ink)" : "var(--axis)"} strokeWidth={on || hub ? 2.5 : 1.5} />
              <text x={p.x} y={p.y + 4} textAnchor="middle" className={hub ? "hub-label" : "coin-label"}>{a.asset}</text>
              {hub && <text x={p.x} y={p.y + r + 18} textAnchor="middle" className="tick">{hub.exchange}</text>}
            </g>
          );
        })}
      </svg>
      {shown && at && (
        <div className="tip" style={{ left: `min(${(at.x / W) * 100}%, calc(100% - 210px))`, top: `${((at.y + 18) / H) * 100}%` }}>
          <b>{shown.asset}</b>
          PageRank {shown.pagerank.toFixed(3)} (#{rank.findIndex((a) => a.asset === shown.asset) + 1} of {rank.length})<br />
          {shown.in_degree} trading pairs{HUBS[shown.asset] ? `, quote currency of ${HUBS[shown.asset]!.exchange}` : ""}
          {best && <><br />Best triangle: {signed(best.gross_bps, 1)} bps before fees</>}
        </div>
      )}
    </div>
  );
}

const order = (asset: string) => {
  const i = SYMBOLS.findIndex((s) => base(s) === asset);
  return i < 0 ? SYMBOLS.length : i;
};
