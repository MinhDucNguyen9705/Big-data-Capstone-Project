"use client";
import {
  CandlestickSeries, ColorType, CrosshairMode, HistogramSeries, LineSeries, createChart, createTextWatermark,
  type IChartApi, type ISeriesApi, type SeriesType, type UTCTimestamp,
} from "lightweight-charts";
import { useCallback, useEffect, useRef, useState } from "react";
import { SECONDS, get, type Bar, type Candles, type Exchange, type Interval } from "@/lib/api";
import { applyPrice, mergeBars } from "@/lib/bars";
import { compact, count, price, pricePrecision, signed, utc } from "@/lib/format";
import { bollinger, ema, rsi, sma, type Series } from "@/lib/indicators";
import { live } from "@/lib/live";
import { css, useTheme } from "@/lib/theme";

export const OVERLAYS = [
  { id: "sma20", label: "SMA 20", color: "--s1" },
  { id: "ema50", label: "EMA 50", color: "--s2" },
  { id: "bb", label: "Bollinger 20", color: "--s3" },
  { id: "rsi", label: "RSI 14", color: "--s1" },
  { id: "trades", label: "Trades", color: "--axis" },
] as const;
export type Overlay = (typeof OVERLAYS)[number]["id"];

const PAGE = 500;
const time = (t: number) => t as UTCTimestamp;

export function CandleChart({ symbol, interval, exchange, overlays }: {
  symbol: string; interval: Interval; exchange: Exchange; overlays: Overlay[];
}) {
  const box = useRef<HTMLDivElement>(null);
  const chart = useRef<IChartApi | null>(null);
  const series = useRef<Record<string, ISeriesApi<SeriesType>>>({});
  const bars = useRef<Bar[]>([]);
  const exhausted = useRef(false);
  const [version, setVersion] = useState(0); // bars changed
  const [hover, setHover] = useState<number | null>(null);
  const [state, setState] = useState<{ loading: boolean; error?: string; missing: string[] }>({ loading: true, missing: [] });
  const { theme } = useTheme();
  const path = `candles/${symbol}?interval=${interval}&exchange=${exchange}`;
  const want = overlays.join();

  const update = useCallback((next: Bar[]) => {
    if (next === bars.current) return;
    bars.current = next;
    setVersion((v) => v + 1);
  }, []);

  // Newest page, then the tail again every 20 s: a live price carries no volume.
  useEffect(() => {
    const abort = new AbortController();
    bars.current = [];
    exhausted.current = false;
    setState({ loading: true, missing: [] });
    const load = async (limit: number) => {
      try {
        const data = await get<Candles>(`${path}&limit=${limit}`, abort.signal);
        const first = !bars.current.length;
        update(mergeBars(bars.current, data.bars));
        setState({ loading: false, missing: data.missing });
        if (first) {
          const fit = Math.round((box.current?.clientWidth ?? 1100) / 9); // bars about 9 px apart
          chart.current?.timeScale().setVisibleLogicalRange({ from: Math.max(data.bars.length - fit, -5), to: Math.max(data.bars.length + 4, 40) });
        }
      } catch (e) {
        if (!abort.signal.aborted) setState((s) => ({ ...s, loading: false, error: (e as Error).message }));
      }
    };
    void load(PAGE);
    const timer = setInterval(() => !document.hidden && void load(bars.current.length ? 10 : PAGE), 20000);
    const stop = live.subscribe(() => {
      const tick = live.tick(symbol, exchange);
      if (tick && bars.current.length) update(applyPrice(bars.current, tick.price, tick.ts, SECONDS[interval]));
    });
    return () => {
      abort.abort();
      clearInterval(timer);
      stop();
    };
  }, [path, symbol, exchange, interval, update]);

  // The chart itself; rebuilt when its panes or colors change.
  useEffect(() => {
    if (!box.current) return;
    const line = (color: string, pane = 0, options = {}) =>
      c.addSeries(LineSeries, { color: css(color), lineWidth: 2, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false, ...options }, pane);
    const c = createChart(box.current, {
      autoSize: true,
      layout: {
        background: { type: ColorType.Solid, color: css("--surface") }, textColor: css("--ink-2"), fontFamily: "system-ui, sans-serif",
        attributionLogo: true, panes: { separatorColor: css("--grid"), enableResize: false },
      },
      grid: { vertLines: { visible: false }, horzLines: { color: css("--grid") } },
      crosshair: { mode: CrosshairMode.Normal },
      rightPriceScale: { borderColor: css("--axis") },
      timeScale: { borderColor: css("--axis"), timeVisible: interval !== "1d", secondsVisible: false },
    });
    const s: Record<string, ISeriesApi<SeriesType>> = {
      candles: c.addSeries(CandlestickSeries, {
        upColor: css("--up"), downColor: css("--down"), wickUpColor: css("--up"), wickDownColor: css("--down"), borderVisible: false,
      }),
      volume: c.addSeries(HistogramSeries, { priceFormat: { type: "volume" }, priceLineVisible: false, lastValueVisible: false, color: css("--axis") }, 1),
    };
    if (want.includes("trades"))
      s.trades = c.addSeries(HistogramSeries, { priceFormat: { type: "volume" }, priceLineVisible: false, lastValueVisible: false, color: css("--axis") }, 2);
    if (want.includes("sma20")) s.sma20 = line("--s1");
    if (want.includes("ema50")) s.ema50 = line("--s2");
    if (want.includes("bb")) {
      s.upper = line("--s3");
      s.lower = line("--s3");
    }
    if (want.includes("rsi")) {
      s.rsi = line("--s1", c.panes().length, { autoscaleInfoProvider: () => ({ priceRange: { minValue: 0, maxValue: 100 } }) });
      for (const level of [30, 70])
        s.rsi.createPriceLine({ price: level, color: css("--ink-2"), lineWidth: 1, lineStyle: 2, axisLabelVisible: true, title: "" });
    }
    c.panes().forEach((pane, i) => pane.setStretchFactor([6, 1.3, 1.5, 1.5][i] ?? 1));
    const names = ["", "Volume", ...(want.includes("trades") ? ["Trades"] : []), ...(want.includes("rsi") ? ["RSI"] : [])];
    c.panes().forEach((pane, i) => names[i] && createTextWatermark(pane, {
      horzAlign: "left", vertAlign: "top", lines: [{ text: names[i], color: css("--ink-2"), fontSize: 11, fontFamily: "system-ui, sans-serif" }],
    }));
    chart.current = c;
    series.current = s;
    c.subscribeCrosshairMove((e) => setHover(e.time === undefined ? null : (e.time as number)));
    let busy = false;
    const abort = new AbortController();
    c.timeScale().subscribeVisibleLogicalRangeChange(async (range) => {
      const oldest = bars.current[0];
      if (!range || range.from > 30 || busy || exhausted.current || !oldest || exchange !== "binance") return;
      busy = true;
      try {
        const page = await get<Candles>(`${path}&limit=${PAGE}&before=${oldest.t}`, abort.signal);
        const known = bars.current.length;
        const next = mergeBars(page.bars, bars.current);
        if (next.length === known && !page.missing.length) exhausted.current = true;
        else {
          const visible = c.timeScale().getVisibleLogicalRange();
          update(next);
          // Keep the reader's place: the new bars push every index to the right.
          requestAnimationFrame(() => {
            const added = next.length - known;
            if (visible && !abort.signal.aborted) c.timeScale().setVisibleLogicalRange({ from: visible.from + added, to: visible.to + added });
          });
        }
      } catch {
        /* the next pan tries again */
      } finally {
        busy = false;
      }
    });
    setVersion((v) => v + 1);
    return () => {
      abort.abort();
      chart.current = null;
      c.remove();
    };
  }, [want, theme, path, interval, exchange, update]);

  useEffect(() => {
    const s = series.current, data = bars.current;
    if (!chart.current || !s.candles) return;
    const closes = data.map((b) => b.c);
    const plot = (name: string, values: () => Series) =>
      s[name]?.setData(values().map((v, i) => (v === null ? { time: time(data[i]!.t) } : { time: time(data[i]!.t), value: v })));
    if (data.length) {
      const precision = pricePrecision(closes.at(-1)!);
      s.candles.applyOptions({ priceFormat: { type: "price", precision, minMove: 10 ** -precision } });
    }
    s.candles.setData(data.map((b) => ({ time: time(b.t), open: b.o, high: b.h, low: b.l, close: b.c })));
    s.volume!.setData(data.map((b) => ({ time: time(b.t), value: b.v })));
    s.trades?.setData(data.map((b) => ({ time: time(b.t), value: b.n })));
    plot("sma20", () => sma(closes, 20));
    plot("ema50", () => ema(closes, 50));
    if (s.upper) {
      const band = bollinger(closes);
      plot("upper", () => band.upper);
      plot("lower", () => band.lower);
    }
    plot("rsi", () => rsi(closes));
  }, [version]);

  const data = bars.current;
  const index = hover === null ? data.length - 1 : data.findIndex((b) => b.t === hover);
  const shown = data[index];
  const at = (values: Series) => values[index];
  const closes = data.map((b) => b.c);
  const readout: [string, string, string][] = [];
  if (shown) {
    if (want.includes("sma20")) readout.push(["SMA 20", "--s1", price(at(sma(closes, 20)))]);
    if (want.includes("ema50")) readout.push(["EMA 50", "--s2", price(at(ema(closes, 50)))]);
    if (want.includes("bb")) {
      const band = bollinger(closes);
      readout.push(["Bollinger", "--s3", `${price(at(band.lower))} – ${price(at(band.upper))}`]);
    }
    if (want.includes("rsi")) readout.push(["RSI", "--s1", at(rsi(closes))?.toFixed(1) ?? "–"]);
  }
  return (
    <>
      <div className="legend">
        {shown && (
          <>
            <span>{interval === "1d" ? new Date(shown.t * 1000).toISOString().slice(0, 10) : utc(shown.t)}</span>
            <span>O <b>{price(shown.o)}</b></span><span>H <b>{price(shown.h)}</b></span>
            <span>L <b>{price(shown.l)}</b></span><span>C <b>{price(shown.c)}</b></span>
            <span><b>{signed(100 * (shown.c / shown.o - 1))}%</b></span><span>Vol <b>{compact(shown.v, "")}</b> ({compact(shown.q)})</span><span>Trades <b>{count(shown.n)}</b></span>
            {readout.map(([label, color, value]) => <span key={label}><i className="key" style={{ borderColor: `var(${color})` }} />{label} <b>{value}</b></span>)}
          </>
        )}
      </div>
      {state.missing.length > 0 && (
        <p className="note warn">{state.missing.includes("history") ? "History could not be read, so older candles are missing." : "Today's candles could not be read, so the chart ends yesterday."}</p>
      )}
      <div className="chart" style={{ height: "min(620px, 72vh)" }} ref={box} role="img" aria-label={`${symbol} candles, ${interval}, ${exchange}`} />
      {!data.length && <p className="empty">{state.error ? `Could not load candles: ${state.error}.` : state.loading ? "Loading candles…" : "No candles for this selection."}</p>}
      {exchange === "coinbase" && <p className="sub">Coinbase candles cover today only; history is stored for Binance.</p>}
    </>
  );
}
