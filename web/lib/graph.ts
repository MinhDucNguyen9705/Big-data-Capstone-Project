// Pure helpers of the Network page: no React, no DOM, so lib/graph.test.ts covers them.

/** "USDT>USD>AVAX>USDT" -> ["USDT", "USD", "AVAX", "USDT"]. */
export const parsePath = (path: string) => path.split(">").filter(Boolean);

/** The legs of a cycle path: [from, to] for each trade. */
export function legs(path: string): [string, string][] {
  const steps = parsePath(path);
  return steps.slice(1).map((to, i) => [steps[i]!, to]);
}

/** Same unordered pair, whatever the direction. */
export const pairKey = (a: string, b: string) => (a < b ? `${a}|${b}` : `${b}|${a}`);

/**
 * Connected components of an undirected graph (union-find), the same notion as GraphFrames' connectedComponents.
 * Groups are sorted by size, then by their first member, so colors stay put while a slider moves.
 */
export function components(nodes: string[], edges: [string, string][]): string[][] {
  const parent = new Map(nodes.map((n) => [n, n]));
  const find = (n: string): string => {
    const p = parent.get(n)!;
    if (p === n) return n;
    const root = find(p);
    parent.set(n, root);
    return root;
  };
  for (const [a, b] of edges) {
    if (!parent.has(a) || !parent.has(b)) continue;
    const ra = find(a), rb = find(b);
    if (ra !== rb) parent.set(ra < rb ? rb : ra, ra < rb ? ra : rb);
  }
  const groups = new Map<string, string[]>();
  for (const n of nodes) groups.set(find(n), [...(groups.get(find(n)) ?? []), n]);
  const order = new Map(nodes.map((n, i) => [n, i]));
  return [...groups.values()]
    .map((g) => g.sort((a, b) => order.get(a)! - order.get(b)!))
    .sort((a, b) => b.length - a.length || order.get(a[0]!)! - order.get(b[0]!)!);
}

/** Points evenly on a circle, the first at the top, clockwise. */
export function onCircle(count: number, cx: number, cy: number, r: number) {
  return Array.from({ length: count }, (_, i) => {
    const angle = -Math.PI / 2 + (2 * Math.PI * i) / count;
    return { x: cx + r * Math.cos(angle), y: cy + r * Math.sin(angle), angle };
  });
}

/** Round axis values between min and max. */
export function ticks(min: number, max: number, count = 4): number[] {
  const raw = (max - min) / count || 1, power = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * power).find((s) => s >= raw)!;
  const out = [];
  for (let v = Math.ceil(min / step) * step; v <= max + 1e-9; v += step) out.push(Number(v.toPrecision(10)));
  return out;
}

/** Runs of consecutive points: a gap of more than `step` ends a run, so a line does not bridge missing hours. */
export function runs<T extends { t: number }>(points: T[], step: number): T[][] {
  const out: T[][] = [];
  for (const p of points) {
    const last = out.at(-1);
    if (last && p.t - last.at(-1)!.t <= step) last.push(p);
    else out.push([p]);
  }
  return out;
}
