"use client";
import { useEffect, useRef, useState } from "react";
import { utc } from "@/lib/format";

const H = 190, M = { l: 52, r: 4, t: 8, b: 22 };
export type TimeBar = { t: number; up: number; down?: number; partial?: boolean };

function ticks(max: number): number[] {
  const raw = max / 4 || 1, power = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * power).find((s) => s >= raw)!;
  return Array.from({ length: Math.floor(max / step) }, (_, i) => (i + 1) * step);
}

/** Bars over time. With `down`, its values hang below the zero line, on the same scale. `step` is seconds per bar. */
export function TimeBars({ data, step, format, tip, label, colors = ["var(--s1)", "var(--down)"] }: {
  data: TimeBar[]; step: number; format: (v: number) => string; tip: (bar: TimeBar) => React.ReactNode; label: string; colors?: [string, string];
}) {
  const box = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(600);
  const [active, setActive] = useState<number | null>(null);
  useEffect(() => {
    if (!box.current) return;
    const observer = new ResizeObserver(([e]) => e && setWidth(e.contentRect.width));
    observer.observe(box.current);
    return () => observer.disconnect();
  }, []);
  if (!data.length) return null;
  const first = data[0]!.t, slots = (data.at(-1)!.t - first) / step + 1; // a missing hour stays an empty slot
  const top = Math.max(...data.map((d) => d.up), 0), bottom = Math.max(...data.map((d) => d.down ?? 0), 0);
  const range = top + bottom || 1, inner = H - M.t - M.b;
  const slot = (width - M.l - M.r) / slots, bar = Math.min(28, Math.max(1, slot - 2));
  const Y = (v: number) => M.t + ((top - v) / range) * inner;
  const X = (t: number) => M.l + ((t - first) / step + 0.5) * slot;
  const every = Math.ceil(slots / Math.max(2, Math.floor(width / 110)));
  const steps = ticks(Math.max(top, bottom));
  const lines = [0, ...steps.filter((v) => v <= top), ...steps.filter((v) => v <= bottom).map((v) => -v)];
  const shown = active === null ? undefined : data[active];
  const pick = (clientX: number) => {
    const at = first + Math.floor((clientX - box.current!.getBoundingClientRect().left - M.l) / slot) * step;
    const i = data.findIndex((d) => d.t === at);
    setActive(i < 0 ? null : i);
  };
  return (
    <div className="chart" ref={box}>
      <svg className="bars" width={width} height={H} role="img" aria-label={label} style={{ display: "block", touchAction: "pan-y" }}
        onPointerMove={(e) => pick(e.clientX)} onPointerDown={(e) => pick(e.clientX)} onPointerLeave={() => setActive(null)}>
        {lines.map((v) => (
          <g key={v}>
            <line x1={M.l} x2={width - M.r} y1={Y(v)} y2={Y(v)} stroke={v === 0 ? "var(--axis)" : "var(--grid)"} />
            <text className="tick" x={M.l - 6} y={Y(v) + 4} textAnchor="end">{format(Math.abs(v))}</text>
          </g>
        ))}
        {data.map((d, i) => (
          <g key={d.t} opacity={(active !== null && active !== i) || d.partial ? 0.5 : 1}>
            {d.up > 0 && <rect x={X(d.t) - bar / 2} width={bar} y={Y(d.up)} height={Math.max(1, Y(0) - Y(d.up))} rx={Math.min(3, bar / 3)} fill={colors[0]} />}
            {!!d.down && <rect x={X(d.t) - bar / 2} width={bar} y={Y(0)} height={Math.max(1, Y(-d.down) - Y(0))} rx={Math.min(3, bar / 3)} fill={colors[1]} />}
          </g>
        ))}
        {Array.from({ length: Math.ceil(slots / every) }, (_, i) => first + i * every * step).map((t) => (
          <text key={t} className="tick" x={X(t)} y={H - 6} textAnchor={t === first ? "start" : "middle"}>{utc(t, slots * step > 26 * 3600)}</text>
        ))}
      </svg>
      {shown && (
        <div className="tip" style={{ top: 0, ...(X(shown.t) > width / 2 ? { right: width - X(shown.t) + 12 } : { left: X(shown.t) + 12 }) }}>
          <b>{utc(shown.t)}</b>{tip(shown)}
        </div>
      )}
    </div>
  );
}
