"use client";
import { useCallback, useEffect, useRef, useState } from "react";

export type Bar = { t: number; o: number; h: number; l: number; c: number; v: number; q: number; n: number };
export type Interval = "1m" | "5m" | "15m" | "1h" | "4h" | "1d";
export const INTERVALS: Interval[] = ["1m", "5m", "15m", "1h", "4h", "1d"];
export const SECONDS: Record<Interval, number> = { "1m": 60, "5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1d": 86400 };
export type Exchange = "binance" | "coinbase";

export type Coin = {
  symbol: string; name: string; price: number | null; price_ts: number | null; change_pct: number | null;
  change_hours: number | null; high: number | null; low: number | null; quote_volume: number | null;
  trades: number | null; trades_per_min: number | null; usual_trades_per_min: number | null; avg_trade: number | null; vwap: number | null;
  market_cap: number | null; spark: number[];
};
export type FearGreed = { ts: number; value: number; classification: string };
/** All coins together per 15 minutes: quote volume, trades, and the minutes that have data. */
export type Activity = { t: number; q: number; n: number; m: number };
export type Whale = {
  id: string; symbol: string; exchange: Exchange; side: "buy" | "sell"; price: number; qty: number; usd: number; ts: number;
};
export type WhaleSums = { buy_usd: number; sell_usd: number; buys: number; sells: number };
export type Whales = {
  hours: number; min_usd: number; largest: Whale[]; newest: Whale[]; missing: string[];
  by_symbol: ({ symbol: string } & WhaleSums)[]; by_hour: ({ t: number } & WhaleSums)[];
  gap: { from: number; to: number | null } | null;
};
export type Overview = { activity: Activity[]; coins: Coin[]; fear_greed: FearGreed[]; as_of: number };
export type Candles = { symbol: string; interval: Interval; exchange: Exchange; bars: Bar[]; missing: string[] };
export type Correlations = { date: string | null; pairs: { symbol_a: string; symbol_b: string; corr: number; n_obs: number }[] };
export type Clusters = {
  date: string | null;
  coins: { symbol: string; cluster_id: number; mean_log_return: number; volatility: number }[];
};
export type Spread = { symbol: string; points: { ts: string; spread_bps: number }[] };
/** GraphFrames results of the nightly batch_graph job: market graph with PageRank, triangles, correlation groups. */
export type Network = {
  date: string | null;
  assets: { asset: string; pagerank: number; in_degree: number; out_degree: number }[];
  edges: { src: string; dst: string; exchange: "binance" | "coinbase" | "peg" }[];
  components: { date: string | null; threshold: number; groups: string[][] };
  cycles: {
    date: string | null; checked: number;
    paths: { path: string; exchange: string; n: number; gross_bps: number; net_bps: number; ts: string }[];
    hours: { t: string; n: number; gross_bps: number; net_bps: number }[];
  };
};
export type Alert = {
  alert_id: string; symbol: string; type: string; severity: string; value: number; threshold: number; ts: string;
};
export type Mover = { rank: number; symbol: string; change_pct: number; updated_at: string };
export type Prediction = {
  symbol: string; model_version: string; ts: string; target_ts: string; prob_up: number; prediction: number;
  n_known: number; accuracy: number | null; baseline: number | null;
};

export async function get<T>(path: string, signal?: AbortSignal): Promise<T> {
  const response = await fetch(`/api/${path}`, { signal });
  if (!response.ok) {
    const body = (await response.json().catch(() => null)) as { detail?: unknown } | null;
    throw new Error(typeof body?.detail === "string" ? body.detail : `request failed (${response.status})`);
  }
  return (await response.json()) as T;
}

/** Load `path`, reload it every `refreshMs`. A failed reload keeps the last data and reports the error beside it. */
export function useApi<T>(path: string, refreshMs = 0) {
  const [state, setState] = useState<{ path: string; data?: T; error?: string }>({ path });
  const latest = useRef(path);
  latest.current = path;
  const load = useCallback(
    async (signal?: AbortSignal) => {
      try {
        const data = await get<T>(path, signal);
        if (latest.current === path) setState({ path, data });
      } catch (e) {
        if (signal?.aborted || latest.current !== path) return;
        setState((s) => ({ path, data: s.path === path ? s.data : undefined, error: (e as Error).message }));
      }
    },
    [path],
  );
  useEffect(() => {
    const abort = new AbortController();
    void load(abort.signal);
    const timer = refreshMs ? setInterval(() => !document.hidden && void load(abort.signal), refreshMs) : undefined;
    return () => {
      abort.abort();
      clearInterval(timer);
    };
  }, [load, refreshMs]);
  const current = state.path === path;
  return { data: current ? state.data : undefined, stale: state.data, error: current ? state.error : undefined, reload: load };
}
