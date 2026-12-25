// Same definitions as gold/indicators (contracts.INDICATORS_SCHEMA), computed here so they work on every interval and on
// the bar that is still open. `null` until a window is full.
export type Series = (number | null)[];

export function sma(values: number[], n: number): Series {
  let sum = 0;
  return values.map((v, i) => {
    sum += v - (i >= n ? values[i - n]! : 0);
    return i >= n - 1 ? sum / n : null;
  });
}

/** alpha = 2/(n+1), seeded with the first SMA. */
export function ema(values: number[], n: number): Series {
  const seed = sma(values, n);
  let last: number | null = null;
  return values.map((v, i) => {
    last = last === null ? seed[i]! : v * (2 / (n + 1)) + last * (1 - 2 / (n + 1));
    return last;
  });
}

/** SMA +/- 2 sample standard deviations. */
export function bollinger(values: number[], n = 20): { upper: Series; lower: Series } {
  const middle = sma(values, n);
  const band = (sign: 1 | -1) =>
    middle.map((m, i) => {
      if (m === null) return null;
      const window = values.slice(i - n + 1, i + 1);
      return m + sign * 2 * Math.sqrt(window.reduce((s, x) => s + (x - m) ** 2, 0) / (n - 1));
    });
  return { upper: band(1), lower: band(-1) };
}

/** Wilder's RSI: needs n price changes, so the first value is at index n. */
export function rsi(values: number[], n = 14): Series {
  let gain = 0, loss = 0;
  return values.map((v, i) => {
    if (i === 0) return null;
    const change = v - values[i - 1]!;
    const up = Math.max(change, 0), down = Math.max(-change, 0);
    if (i <= n) {
      gain += up / n;
      loss += down / n;
      if (i < n) return null;
    } else {
      gain = (gain * (n - 1) + up) / n;
      loss = (loss * (n - 1) + down) / n;
    }
    return loss === 0 ? (gain === 0 ? 50 : 100) : 100 - 100 / (1 + gain / loss);
  });
}
