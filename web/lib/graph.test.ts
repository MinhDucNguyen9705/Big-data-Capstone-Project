import { describe, expect, test } from "vitest";
import { components, legs, onCircle, pairKey, parsePath, runs, ticks } from "./graph";

describe("graph", () => {
  test("cycle paths split into their trades", () => {
    expect(parsePath("USDT>USD>AVAX>USDT")).toEqual(["USDT", "USD", "AVAX", "USDT"]);
    expect(legs("USDT>USD>AVAX>USDT")).toEqual([["USDT", "USD"], ["USD", "AVAX"], ["AVAX", "USDT"]]);
    expect(pairKey("USD", "AVAX")).toBe(pairKey("AVAX", "USD"));
  });
  test("connected components, largest first, members in node order", () => {
    const nodes = ["BTC", "ETH", "SOL", "LTC", "XRP"];
    expect(components(nodes, [["SOL", "BTC"], ["ETH", "SOL"], ["XRP", "LTC"]])).toEqual([["BTC", "ETH", "SOL"], ["LTC", "XRP"]]);
    expect(components(nodes, [])).toEqual(nodes.map((n) => [n]));
    expect(components(["A", "B"], [["A", "Z"]])).toEqual([["A"], ["B"]]); // an edge to an unknown node is ignored
  });
  test("circle starts at the top", () => {
    const [top, right] = onCircle(4, 0, 0, 10);
    expect(top!.x).toBeCloseTo(0);
    expect(top!.y).toBeCloseTo(-10);
    expect(right!.x).toBeCloseTo(10);
  });
  test("ticks are round and inside the range", () => {
    expect(ticks(-48, 24)).toEqual([-40, -20, 0, 20]);
    expect(ticks(0, 1)).toEqual([0, 0.25, 0.5, 0.75, 1]);
  });
  test("runs break at gaps", () => {
    const p = (t: number) => ({ t });
    expect(runs([p(0), p(3600), p(10800), p(14400)], 3600).map((r) => r.length)).toEqual([2, 2]);
  });
});
