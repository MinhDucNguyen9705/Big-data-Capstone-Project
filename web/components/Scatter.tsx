"use client";
import { useState } from "react";
import type { Clusters } from "@/lib/api";
import { signed } from "@/lib/format";
import { base } from "@/lib/symbols";

const W = 560, H = 330, M = { l: 58, r: 48, t: 14, b: 42 };
// Three hues are the most that stay apart for every reader in a scatter; further clusters are gray and named by label.
const COLORS = ["var(--s1)", "var(--s2)", "var(--s3)"];

function ticks(min: number, max: number, count = 4): number[] {
  const raw = (max - min) / count, power = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 5, 10].map((m) => m * power).find((s) => s >= raw)!;
  const out = [];
  for (let v = Math.ceil(min / step) * step; v <= max + 1e-12; v += step) out.push(Number(v.toPrecision(10)));
  return out;
}

export function Scatter({ coins }: { coins: Clusters["coins"] }) {
  const [active, setActive] = useState<string | null>(null);
  const points = coins.map((c) => ({ ...c, x: 100 * c.volatility, y: 100 * c.mean_log_return }));
  const range = (values: number[]) => {
    const min = Math.min(...values), max = Math.max(...values), pad = (max - min || Math.abs(max) || 1) * 0.12;
    return [min - pad, max + pad] as const;
  };
  const [x0, x1] = range(points.map((p) => p.x)), [y0, y1] = range(points.map((p) => p.y));
  const X = (v: number) => M.l + ((v - x0) / (x1 - x0)) * (W - M.l - M.r);
  const Y = (v: number) => H - M.b - ((v - y0) / (y1 - y0)) * (H - M.t - M.b);
  const ids = [...new Set(points.map((p) => p.cluster_id))].sort((a, b) => a - b);
  const color = (id: number) => COLORS[ids.indexOf(id)] ?? "var(--ink-2)";
  // Labels: right of the dot, moved down when another label is already there.
  const placed: { x: number; y: number }[] = [];
  const labels = [...points].sort((a, b) => Y(a.y) - Y(b.y)).map((p) => {
    const x = X(p.x) + 9;
    let y = Y(p.y) + 4;
    while (placed.some((q) => Math.abs(q.x - x) < 38 && Math.abs(q.y - y) < 12)) y += 3;
    placed.push({ x, y });
    return { symbol: p.symbol, x, y };
  });
  const shown = points.find((p) => p.symbol === active);
  return (
    <div className="chart">
      <div className="legend">{ids.map((id, i) => <span key={id}><i className="dot" style={{ background: color(id) }} />Group {i + 1}</span>)}</div>
      <svg className="scatter" viewBox={`0 0 ${W} ${H}`} width="100%" role="group" aria-label="Average hourly return against volatility">
        {ticks(y0, y1).map((v) => <g key={v}><line x1={M.l} x2={W - M.r} y1={Y(v)} y2={Y(v)} stroke="var(--grid)" /><text className="tick" x={M.l - 6} y={Y(v) + 4} textAnchor="end">{v.toFixed(3)}</text></g>)}
        {ticks(x0, x1).map((v) => <text key={v} className="tick" x={X(v)} y={H - M.b + 16} textAnchor="middle">{v.toFixed(2)}</text>)}
        <line x1={M.l} x2={W - M.r} y1={H - M.b} y2={H - M.b} stroke="var(--axis)" />
        <text className="tick" x={(M.l + W - M.r) / 2} y={H - 6} textAnchor="middle">Volatility, % per hour</text>
        <text className="tick" transform={`translate(12 ${(H - M.b + M.t) / 2}) rotate(-90)`} textAnchor="middle">Average return, % per hour</text>
        {labels.map((l) => <text key={l.symbol} x={l.x} y={l.y}>{base(l.symbol)}</text>)}
        {points.map((p) => (
          <g key={p.symbol} tabIndex={0} role="img" aria-label={`${base(p.symbol)}: group ${ids.indexOf(p.cluster_id) + 1}, volatility ${p.x.toFixed(2)}%, return ${p.y.toFixed(4)}%`}
            onPointerEnter={() => setActive(p.symbol)} onPointerLeave={() => setActive(null)} onFocus={() => setActive(p.symbol)} onBlur={() => setActive(null)}>
            <circle cx={X(p.x)} cy={Y(p.y)} r="14" fill="transparent" />
            <circle cx={X(p.x)} cy={Y(p.y)} r={active === p.symbol ? 6.5 : 5} fill={color(p.cluster_id)} stroke="var(--surface)" strokeWidth="2" />
          </g>
        ))}
      </svg>
      {shown && (
        <div className="tip" style={{ left: `min(${(X(shown.x) / W) * 100}%, calc(100% - 170px))`, top: `${(Y(shown.y) / H) * 100}%` }}>
          <b>{base(shown.symbol)}</b>Volatility {shown.x.toFixed(2)}% per hour<br />Return {signed(shown.y, 4)}% per hour
        </div>
      )}
    </div>
  );
}
