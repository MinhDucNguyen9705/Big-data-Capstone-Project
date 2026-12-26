"use client";
import { useEffect, useRef, useState } from "react";
import type { Network } from "@/lib/api";
import { count, signed, utc } from "@/lib/format";
import { runs, ticks } from "@/lib/graph";

const H = 230, M = { l: 48, r: 12, t: 12, b: 26 }, HOUR = 3600;
type Hour = { t: number; n: number; gross: number; net: number };

/** Best triangle per hour: its return before fees and after them. The band between the two lines is the fees. */
export function CycleChart({ hours }: { hours: Network["cycles"]["hours"] }) {
  const box = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(600);
  const [active, setActive] = useState<Hour | null>(null);
  useEffect(() => {
    if (!box.current) return;
    const observer = new ResizeObserver(([e]) => e && setWidth(e.contentRect.width));
    observer.observe(box.current);
    return () => observer.disconnect();
  }, []);
  const data: Hour[] = hours.map((h) => ({ t: Date.parse(h.t) / 1000, n: h.n, gross: h.gross_bps, net: h.net_bps }));
  if (!data.length) return null;
  const t0 = data[0]!.t, t1 = Math.max(data.at(-1)!.t, t0 + HOUR);
  const lo = Math.min(0, ...data.map((d) => d.net)), hi = Math.max(0, ...data.map((d) => d.gross));
  const pad = (hi - lo) * 0.08 || 1, y0 = lo - pad, y1 = hi + pad;
  const X = (t: number) => M.l + ((t - t0) / (t1 - t0)) * (width - M.l - M.r);
  const Y = (v: number) => M.t + ((y1 - v) / (y1 - y0)) * (H - M.t - M.b);
  const line = (r: Hour[], key: "gross" | "net") => r.map((d, i) => `${i ? "L" : "M"}${X(d.t).toFixed(1)},${Y(d[key]).toFixed(1)}`).join("");
  const band = (r: Hour[]) => `${line(r, "gross")}${[...r].reverse().map((d) => `L${X(d.t).toFixed(1)},${Y(d.net).toFixed(1)}`).join("")}Z`;
  const parts = runs(data, HOUR);
  const days = [...new Set(data.map((d) => Math.floor(d.t / 86400) * 86400))].filter((d) => d > t0);
  const pick = (clientX: number) => {
    const x = clientX - box.current!.getBoundingClientRect().left;
    const t = t0 + ((x - M.l) / (width - M.l - M.r)) * (t1 - t0);
    const near = data.reduce((a, b) => (Math.abs(b.t - t) < Math.abs(a.t - t) ? b : a));
    setActive(Math.abs(near.t - t) <= HOUR ? near : null);
  };
  return (
    <div className="chart" ref={box} onPointerMove={(e) => pick(e.clientX)} onPointerLeave={() => setActive(null)}>
      <div className="legend">
        <span><i className="key" style={{ borderColor: "var(--s1)" }} />Before fees</span>
        <span><i className="key" style={{ borderColor: "var(--down)" }} />After fees</span>
        <span><i className="box" style={{ background: "rgba(var(--neg), 0.14)" }} />Fees (71 bps a triangle)</span>
      </div>
      <svg className="bars" width={width} height={H} role="img"
        aria-label={`Best triangle per hour over ${parts.length ? Math.round((t1 - t0) / 86400) || 1 : 0} days: at most ${signed(hi, 1)} bps before fees, always below zero after them`}>
        {ticks(y0, y1, 6).map((v) => (
          <g key={v}>
            <line x1={M.l} x2={width - M.r} y1={Y(v)} y2={Y(v)} stroke={v === 0 ? "var(--axis)" : "var(--grid)"} />
            <text className="tick" x={M.l - 6} y={Y(v) + 4} textAnchor="end">{v > 0 ? `+${v}` : v}</text>
          </g>
        ))}
        {days.map((d) => (
          <g key={d}>
            <line x1={X(d)} x2={X(d)} y1={M.t} y2={H - M.b} stroke="var(--grid)" strokeDasharray="2 4" />
            <text className="tick" x={X(d) + 4} y={H - 8} textAnchor={X(d) > width - 60 ? "end" : "start"}>{utc(d).split(",")[0]}</text>
          </g>
        ))}
        <text className="tick" x={M.l} y={H - 8}>{utc(t0).split(",")[0]}</text>
        {parts.map((r) => <path key={r[0]!.t} d={band(r)} fill="rgba(var(--neg), 0.14)" />)}
        {parts.map((r) => <path key={`g${r[0]!.t}`} d={line(r, "gross")} fill="none" stroke="var(--s1)" strokeWidth="2" strokeLinejoin="round" />)}
        {parts.map((r) => <path key={`n${r[0]!.t}`} d={line(r, "net")} fill="none" stroke="var(--down)" strokeWidth="2" strokeLinejoin="round" />)}
        {parts.filter((r) => r.length === 1).map((r) => (
          <g key={`p${r[0]!.t}`}><circle cx={X(r[0]!.t)} cy={Y(r[0]!.gross)} r="2.5" fill="var(--s1)" /><circle cx={X(r[0]!.t)} cy={Y(r[0]!.net)} r="2.5" fill="var(--down)" /></g>
        ))}
        {active && (
          <g>
            <line x1={X(active.t)} x2={X(active.t)} y1={M.t} y2={H - M.b} stroke="var(--axis)" />
            <circle cx={X(active.t)} cy={Y(active.gross)} r="4" fill="var(--s1)" stroke="var(--surface)" strokeWidth="2" />
            <circle cx={X(active.t)} cy={Y(active.net)} r="4" fill="var(--down)" stroke="var(--surface)" strokeWidth="2" />
          </g>
        )}
      </svg>
      {active && (
        <div className="tip" style={{ left: Math.min(X(active.t) + 12, width - 190), top: Math.max(0, Y(active.gross) - 10) }}>
          <b>{utc(active.t)}–{utc(active.t + HOUR, false)}</b>
          Before fees {signed(active.gross, 1)} bps<br />After fees {signed(active.net, 1)} bps<br />{count(active.n)} triangles checked
        </div>
      )}
      {data.length > 1 && <p className="sub">Hours without a line had no minute with prices on both exchanges (Coinbase data is missing then).</p>}
    </div>
  );
}
