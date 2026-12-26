import { describe, expect, test } from "vitest";
import { applyPrice, mergeBars } from "./bars";
import { ago, compact, count, price, signed, signedUsd } from "./format";
import { bollinger, ema, rsi, sma } from "./indicators";

const bar = (t: number, c: number) => ({ t, o: c, h: c, l: c, c, v: 1, q: 1, n: 1 });

describe("indicators", () => {
  test("windows are null until full", () => {
    expect(sma([1, 2, 3, 4], 3)).toEqual([null, null, 2, 3]);
    expect(ema([1, 2, 3, 5], 3)).toEqual([null, null, 2, 3.5]);
    expect(rsi([1, 2, 3], 3)).toEqual([null, null, null]);
  });
  test("RSI matches Wilder's published example", () => {
    const closes = [44.34, 44.09, 44.15, 43.61, 44.33, 44.83, 45.1, 45.42, 45.84, 46.08, 45.89, 46.03, 45.61, 46.28, 46.28, 46.0];
    const out = rsi(closes);
    expect(out[13]).toBeNull();
    expect(out[14]).toBeCloseTo(70.46, 1);
    expect(out[15]).toBeCloseTo(66.25, 1);
  });
  test("RSI limits", () => {
    expect(rsi([1, 2, 3, 4], 3)[3]).toBe(100);
    expect(rsi([1, 1, 1, 1], 3)[3]).toBe(50);
  });
  test("Bollinger uses the sample deviation", () => {
    const { upper, lower } = bollinger([1, 2, 3], 3);
    expect([lower[2], upper[2]]).toEqual([0, 4]);
  });
});

describe("live bars", () => {
  const bars = [bar(0, 10), bar(60, 10)];
  test("a price moves the open bar", () => {
    expect(applyPrice(bars, 12, 119_999, 60).at(-1)).toMatchObject({ t: 60, o: 10, h: 12, l: 10, c: 12 });
  });
  test("a price after its end opens the next bar at the last close", () => {
    expect(applyPrice(bars, 9, 120_000, 60).at(-1)).toMatchObject({ t: 120, o: 10, h: 10, l: 9, c: 9 });
  });
  test("a late price changes nothing", () => expect(applyPrice(bars, 99, 30_000, 60)).toBe(bars));
  test("merging keeps one bar per time, the newer one", () => {
    expect(mergeBars([bar(0, 1), bar(60, 1)], [bar(60, 2), bar(120, 2)]).map((b) => b.c)).toEqual([1, 2, 2]);
  });
});

test("formats", () => {
  expect([price(49881.77), price(0.1325), price(null)]).toEqual(["49,881.77", "0.1325", "–"]);
  expect([compact(1_006_296_122_150), signed(-1.234), signed(0)]).toEqual(["$1.01T", "−1.23", "0.00"]);
  expect([signedUsd(-1_500_000), signedUsd(0), count(1234.6), count(null)]).toEqual(["−$1.5M", "$0", "1,235", "–"]);
  expect([ago(0, 59_000), ago(0, 3_600_000), ago(0, 90_000_000)]).toEqual(["59s ago", "1h ago", "1d ago"]);
});
