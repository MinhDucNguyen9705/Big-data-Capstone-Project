import type { Bar } from "./api";

/** Apply a live price to the newest bar, or open the next one. Late prices (older than the last bar) change nothing. */
export function applyPrice(bars: Bar[], price: number, tsMs: number, seconds: number): Bar[] {
  const last = bars.at(-1);
  const t = Math.floor(tsMs / 1000 / seconds) * seconds;
  if (!last || t < last.t) return bars;
  if (t === last.t) {
    if (price === last.c && price <= last.h && price >= last.l) return bars;
    return [...bars.slice(0, -1), { ...last, c: price, h: Math.max(last.h, price), l: Math.min(last.l, price) }];
  }
  return [...bars, { t, o: last.c, h: Math.max(last.c, price), l: Math.min(last.c, price), c: price, v: 0, q: 0, n: 0 }];
}

/** Union by open time; `newer` wins. */
export function mergeBars(older: Bar[], newer: Bar[]): Bar[] {
  const byTime = new Map([...older, ...newer].map((b) => [b.t, b]));
  return [...byTime.values()].sort((a, b) => a.t - b.t);
}
