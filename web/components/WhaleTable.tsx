"use client";
import type { Whale, Whales } from "@/lib/api";
import { ago, compact, price, utc } from "@/lib/format";
import { CoinLink } from "./ui";

export const Side = ({ side }: { side: Whale["side"] }) => (
  <span className={`delta ${side === "buy" ? "up" : "down"}`}>{side === "buy" ? "▲ Buy" : "▼ Sell"}</span>
);

export function WhaleTable({ trades, hideCoin }: { trades: Whale[]; hideCoin?: boolean }) {
  return (
    <div className="scroll tall">
      <table>
        <thead><tr>{!hideCoin && <th>Coin</th>}<th>Side</th><th className="num">Size</th><th className="num hide-s">Price</th><th className="hide-s">Exchange</th><th className="num">When</th></tr></thead>
        <tbody>
          {trades.map((w) => (
            <tr key={w.id}>
              {!hideCoin && <td><CoinLink symbol={w.symbol} /></td>}
              <td><Side side={w.side} /></td>
              <td className="num"><b>{compact(w.usd)}</b></td>
              <td className="num hide-s">{price(w.price)}</td>
              <td className="hide-s">{w.exchange === "binance" ? "Binance" : "Coinbase"}</td>
              <td className="num" title={new Date(w.ts).toISOString()}>{ago(w.ts)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

/** Says which trades are not in the answer, instead of letting a hole look like a quiet market. */
export function WhaleGap({ data }: { data: Whales }) {
  if (data.missing.length) return <p className="note warn">History could not be read: only trades seen live are shown.</p>;
  if (!data.gap) return null;
  const from = utc(data.gap.from / 1000);
  return (
    <p className="note warn">
      Trades {data.gap.to ? `between ${from} and ${utc(data.gap.to / 1000)}` : `after ${from}`} UTC are missing. The hourly data job adds them.
    </p>
  );
}
