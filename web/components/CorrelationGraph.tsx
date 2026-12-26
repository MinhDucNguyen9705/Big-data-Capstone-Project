"use client";
import { useState } from "react";
import type { Correlations } from "@/lib/api";
import { components, onCircle } from "@/lib/graph";
import { SYMBOLS, base } from "@/lib/symbols";

const W = 520, H = 400, R = 148, CX = W / 2, CY = H / 2 + 4;
// As in Scatter: three hues stay apart for every reader; further groups and coins on their own are gray.
const GROUP = ["var(--s1)", "var(--s2)", "var(--s3)"];

/**
 * Coins linked when the 30-day correlation of their hourly returns is above `threshold`; colors are the connected
 * components, recomputed in the browser as the threshold moves (the nightly GraphFrames job uses `nightly`).
 */
export function CorrelationGraph({ data, threshold, onThreshold, nightly }: {
  data: Correlations; threshold: number; onThreshold: (v: number) => void; nightly?: { threshold: number; groups: number; date: string | null };
}) {
  const [active, setActive] = useState<string | null>(null);
  const [edge, setEdge] = useState<string | null>(null);
  const nodes = SYMBOLS.filter((s) => data.pairs.some((p) => p.symbol_a === s || p.symbol_b === s));
  const points = onCircle(nodes.length, CX, CY, R);
  const at = new Map(nodes.map((n, i) => [n, points[i]!]));
  const links = data.pairs
    .filter((p) => p.corr > threshold && at.has(p.symbol_a) && at.has(p.symbol_b))
    .sort((a, b) => a.corr - b.corr); // strongest drawn last, on top
  const groups = components(nodes, links.map((l) => [l.symbol_a, l.symbol_b]));
  const color = new Map<string, string>();
  groups.forEach((g, i) => g.forEach((n) => color.set(n, g.length > 1 ? GROUP[i] ?? "var(--ink-2)" : "var(--axis)")));
  const near = (n: string) => new Set(links.flatMap((l) => (l.symbol_a === n ? [l.symbol_b] : l.symbol_b === n ? [l.symbol_a] : [])));
  const neighbors = active ? near(active) : null;
  const strength = (c: number) => (c - threshold) / Math.max(1e-6, 1 - threshold);
  const width = (c: number) => 0.8 + 3.4 * strength(c);
  const shownEdge = links.find((l) => `${l.symbol_a}|${l.symbol_b}` === edge);
  const top = active
    ? data.pairs.filter((p) => p.symbol_a === active || p.symbol_b === active).sort((a, b) => b.corr - a.corr).slice(0, 3)
    : [];
  const tipAt = active ? at.get(active) : shownEdge ? mid(at.get(shownEdge.symbol_a)!, at.get(shownEdge.symbol_b)!) : undefined;
  return (
    <div className="chart">
      <div className="controls slider">
        <label htmlFor="corr-threshold">Link coins above</label>
        <input id="corr-threshold" type="range" min="0.5" max="0.95" step="0.01" value={threshold}
          onChange={(e) => onThreshold(Number(e.target.value))} />
        <b className="num">{threshold.toFixed(2)}</b>
        <span className="sub">{plural(links.length, "link")}, {plural(groups.filter((g) => g.length > 1).length, "group")}, {groups.filter((g) => g.length === 1).length} on their own</span>
        {nightly && Math.abs(threshold - nightly.threshold) > 1e-9 && (
          <button type="button" className="chip" onClick={() => onThreshold(nightly.threshold)}>Reset to {nightly.threshold.toFixed(2)}</button>
        )}
      </div>
      <div className="corr">
      <div className="chart">
      <svg className="net" viewBox={`0 0 ${W} ${H}`} width="100%" role="group" aria-label={`Correlation network at ${threshold.toFixed(2)}: ${groups.filter((g) => g.length > 1).length} groups`}>
        <circle cx={CX} cy={CY} r={R} fill="none" stroke="var(--grid)" strokeDasharray="2 6" />
        {links.map((l) => {
          const a = at.get(l.symbol_a)!, b = at.get(l.symbol_b)!, key = `${l.symbol_a}|${l.symbol_b}`;
          const on = active ? l.symbol_a === active || l.symbol_b === active : edge ? edge === key : true;
          const same = color.get(l.symbol_a);
          return (
            <g key={key} onPointerEnter={() => setEdge(key)} onPointerLeave={() => setEdge(null)}>
              <line x1={a.x} y1={a.y} x2={b.x} y2={b.y} stroke="transparent" strokeWidth="12" />
              <line x1={a.x} y1={a.y} x2={b.x} y2={b.y} className="edge" strokeLinecap="round"
                stroke={`color-mix(in oklab, ${same} ${Math.round(30 + 60 * strength(l.corr))}%, var(--neutral))`}
                strokeWidth={on && (active || edge) ? width(l.corr) + 1 : width(l.corr)} opacity={on ? 1 : 0.08} />
            </g>
          );
        })}
        {nodes.map((n, i) => {
          const p = points[i]!, dim = neighbors && n !== active && !neighbors.has(n);
          const out = { x: CX + (R + 26) * Math.cos(p.angle), y: CY + (R + 26) * Math.sin(p.angle) };
          const anchor = Math.abs(Math.cos(p.angle)) < 0.3 ? "middle" : Math.cos(p.angle) > 0 ? "start" : "end";
          return (
            <g key={n} className="node" tabIndex={0} role="img" opacity={dim ? 0.3 : 1}
              aria-label={`${base(n)}: ${near(n).size} links`}
              onPointerEnter={() => setActive(n)} onPointerLeave={() => setActive(null)} onFocus={() => setActive(n)} onBlur={() => setActive(null)}>
              <circle cx={p.x} cy={p.y} r="20" fill="transparent" />
              <circle cx={p.x} cy={p.y} r={active === n ? 11 : 9} fill={color.get(n)} stroke="var(--surface)" strokeWidth="3" />
              <text x={out.x} y={out.y + 4} textAnchor={anchor} className="coin-label">{base(n)}</text>
            </g>
          );
        })}
      </svg>
      {tipAt && (active || shownEdge) && (
        <div className="tip" style={{ left: `min(${(tipAt.x / W) * 100}%, calc(100% - 170px))`, top: `${((tipAt.y + 14) / H) * 100}%` }}>
          {active ? (
            <><b>{base(active)}</b>{top.map((p) => <span key={p.symbol_a + p.symbol_b}>{base(p.symbol_a === active ? p.symbol_b : p.symbol_a)} {p.corr.toFixed(2)}<br /></span>)}</>
          ) : shownEdge && (
            <><b>{base(shownEdge.symbol_a)} and {base(shownEdge.symbol_b)}</b>correlation {shownEdge.corr.toFixed(3)}, {shownEdge.n_obs} hours</>
          )}
        </div>
      )}
      </div>
      <div className="side">
        <h3>Strongest links</h3>
        <ul className="links" onPointerLeave={() => setEdge(null)}>
          {[...links].reverse().slice(0, 8).map((l) => {
            const key = `${l.symbol_a}|${l.symbol_b}`;
            return (
              <li key={key} className={edge === key || (active && (l.symbol_a === active || l.symbol_b === active)) ? "on" : ""}
                onPointerEnter={() => setEdge(key)}>
                <span>{base(l.symbol_a)} · {base(l.symbol_b)}</span>
                <span className="bar"><i style={{ width: `${Math.max(4, 100 * strength(l.corr))}%`, background: color.get(l.symbol_a) }} /></span>
                <span className="num">{l.corr.toFixed(2)}</span>
              </li>
            );
          })}
        </ul>
        {!links.length && <p className="sub">No pair is above {threshold.toFixed(2)}.</p>}
        <h3>Groups</h3>
        <div className="legend groups">
          {groups.filter((g) => g.length > 1).map((g, i) => (
            <span key={g[0]}><i className="dot" style={{ background: GROUP[i] ?? "var(--ink-2)" }} />{g.map(base).join(", ")}</span>
          ))}
          {groups.some((g) => g.length === 1) && (
            <span><i className="dot" style={{ background: "var(--axis)" }} />On their own: {groups.filter((g) => g.length === 1).map((g) => base(g[0]!)).join(", ")}</span>
          )}
        </div>
        {nightly && (
          <p className="sub">The nightly GraphFrames job (connected components{nightly.date ? `, ${nightly.date}` : ""}) links above {nightly.threshold.toFixed(2)} and found {plural(nightly.groups, "group")}, coins on their own included.</p>
        )}
      </div>
      </div>
    </div>
  );
}

const mid = (a: { x: number; y: number }, b: { x: number; y: number }) => ({ x: (a.x + b.x) / 2, y: (a.y + b.y) / 2 });

const plural = (n: number, word: string) => `${n} ${word}${n === 1 ? "" : "s"}`;
