import { readFileSync } from "node:fs";
import { expect, test } from "vitest";
import { BINANCE_ONLY, SYMBOLS } from "./symbols";

test("symbols match conf/symbols.yaml", () => {
  const entries = readFileSync(new URL("../../conf/symbols.yaml", import.meta.url), "utf8").split("- canonical: ").slice(1);
  expect(SYMBOLS).toEqual(entries.map((e) => e.split(/\s/)[0]));
  expect([...BINANCE_ONLY]).toEqual(entries.filter((e) => !e.includes("coinbase:")).map((e) => e.split(/\s/)[0]));
});
