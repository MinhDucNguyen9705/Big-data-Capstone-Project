"use client";
import { ColorType, LineSeries, createChart, type UTCTimestamp } from "lightweight-charts";
import { useEffect, useRef, useState } from "react";
import type { Spread } from "@/lib/api";
import { signed, utc } from "@/lib/format";
import { css, useTheme } from "@/lib/theme";

export function SpreadChart({ points }: { points: Spread["points"] }) {
  const box = useRef<HTMLDivElement>(null);
  const { theme } = useTheme();
  const [hover, setHover] = useState<{ t: number; v: number } | null>(null);
  useEffect(() => {
    if (!box.current) return;
    const chart = createChart(box.current, {
      autoSize: true,
      layout: { background: { type: ColorType.Solid, color: css("--surface") }, textColor: css("--ink-2"), fontFamily: "system-ui, sans-serif", attributionLogo: true },
      grid: { vertLines: { visible: false }, horzLines: { color: css("--grid") } },
      rightPriceScale: { borderColor: css("--axis") },
      timeScale: { borderColor: css("--axis"), timeVisible: true },
    });
    const line = chart.addSeries(LineSeries, { color: css("--s1"), lineWidth: 2, priceLineVisible: false, priceFormat: { type: "price", precision: 1, minMove: 0.1 } });
    line.createPriceLine({ price: 0, color: css("--ink-2"), lineWidth: 1, lineStyle: 2, axisLabelVisible: false, title: "same price" });
    line.setData(points.map((p) => ({ time: (Date.parse(p.ts) / 1000) as UTCTimestamp, value: p.spread_bps })));
    chart.timeScale().fitContent();
    chart.subscribeCrosshairMove((e) => {
      const at = e.seriesData.get(line) as { value?: number } | undefined;
      setHover(at?.value === undefined ? null : { t: e.time as number, v: at.value });
    });
    return () => chart.remove();
  }, [points, theme]);
  const last = points.at(-1)!;
  const shown = hover ?? { t: Date.parse(last.ts) / 1000, v: last.spread_bps };
  return (
    <>
      <div className="legend"><span>{utc(shown.t)}</span><span><b>{signed(shown.v, 1)} bps</b></span></div>
      <div ref={box} className="chart" style={{ height: 280 }} role="img" aria-label="Coinbase minus Binance price in basis points" />
    </>
  );
}
