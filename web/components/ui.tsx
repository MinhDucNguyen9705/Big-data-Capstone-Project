"use client";
import Link from "next/link";
import { count, price as formatPrice, signed } from "@/lib/format";
import { useTick } from "@/lib/live";
import { base } from "@/lib/symbols";

export function Delta({ value, digits = 2, suffix = "%" }: { value: number | null | undefined; digits?: number; suffix?: string }) {
  if (value == null) return <span className="sub">–</span>;
  const direction = value > 0 ? "up" : value < 0 ? "down" : "";
  return <span className={`delta ${direction}`}>{value > 0 ? "▲ " : value < 0 ? "▼ " : ""}{signed(value, digits)}{suffix}</span>;
}

/** Live price; flashes in the direction it moved. */
export function LivePrice({ symbol, fallback }: { symbol: string; fallback?: number | null }) {
  const tick = useTick(symbol);
  const value = tick?.price ?? fallback;
  const moved = tick?.previous === undefined ? "" : tick.price > tick.previous ? "flash-up" : "flash-down";
  return <span key={tick?.price} className={moved}>{formatPrice(value)}</span>;
}

export function LiveChange({ symbol, price, change }: { symbol: string; price: number | null; change: number | null }) {
  const tick = useTick(symbol);
  // The API's change and price give the reference price; the live price moves the change between two refreshes.
  const open = price != null && change != null ? price / (1 + change / 100) : null;
  return <Delta value={tick && open ? 100 * (tick.price / open - 1) : change} />;
}

/** Trades per minute now, and how that compares with the coin's usual pace. */
export function Pace({ now, usual }: { now: number | null; usual: number | null }) {
  return <>{count(now)}{now != null && !!usual && <small className="sub"> {(now / usual).toFixed(1)}×</small>}</>;
}

export const CoinLink = ({ symbol, name }: { symbol: string; name?: string }) => (
  <Link className="coin" href={`/coin/${symbol}`}>{base(symbol)}{name && <small>{name}</small>}</Link>
);

export function Segmented<T extends string>({ label, options, value, onChange }: {
  label: string; options: readonly (readonly [T, string])[]; value: T; onChange: (v: T) => void;
}) {
  return (
    <div className="seg" role="group" aria-label={label}>
      {options.map(([v, text]) => (
        <button key={v} type="button" aria-pressed={v === value} onClick={() => onChange(v)}>{text}</button>
      ))}
    </div>
  );
}

/** Loading, failure and emptiness, told apart. */
export function Placeholder({ error, loading, children }: { error?: string; loading: boolean; children: React.ReactNode }) {
  return <p className="empty" role={error ? "alert" : undefined}>{error ? `Could not load this: ${error}.` : loading ? "Loading…" : children}</p>;
}

export function Sparkline({ values }: { values: number[] }) {
  if (values.length < 2) return null;
  const min = Math.min(...values), span = Math.max(...values) - min || 1;
  const points = values.map((v, i) => `${(2 + (i / (values.length - 1)) * 96).toFixed(1)},${(26 - ((v - min) / span) * 24).toFixed(1)}`);
  return (
    <svg width="100" height="28" viewBox="0 0 100 28" aria-hidden="true">
      <polyline points={points.join(" ")} fill="none" stroke="var(--s1)" strokeWidth="2" strokeLinejoin="round" strokeLinecap="round" />
    </svg>
  );
}
