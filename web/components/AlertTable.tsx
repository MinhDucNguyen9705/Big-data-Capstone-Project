"use client";
import type { Alert } from "@/lib/api";
import { ago, signed } from "@/lib/format";
import { CoinLink } from "./ui";

const TYPES: Record<string, (a: Alert) => string> = {
  volume_spike: (a) => `Volume spike: ${a.value.toFixed(1)}× the usual minute`,
  whale_trade: (a) => `Large trade: $${Math.round(a.value).toLocaleString("en-US")}`,
  pump_dump: (a) => `Fast price ${a.value < 0 ? "drop" : "rise"}: ${signed(a.value)}%`,
};
const text = (a: Alert) => TYPES[a.type]?.(a) ?? `${a.type.replaceAll("_", " ")}: ${a.value.toFixed(2)} (limit ${a.threshold})`;
const SEVERITY: Record<string, [string, string]> = { critical: ["●", "--critical"], warning: ["▲", "--warn"] };

export function AlertTable({ alerts, hideCoin }: { alerts: Alert[]; hideCoin?: boolean }) {
  return (
    <div className="scroll">
      <table>
        <thead><tr>{!hideCoin && <th>Coin</th>}<th>What happened</th><th>Severity</th><th className="num">When</th></tr></thead>
        <tbody>
          {alerts.map((a) => {
            const [icon, color] = SEVERITY[a.severity] ?? ["■", "--axis"];
            return (
              <tr key={a.alert_id}>
                {!hideCoin && <td><CoinLink symbol={a.symbol} /></td>}
                <td>{text(a)}</td>
                <td><span className="sev"><i style={{ color: `var(${color})`, fontStyle: "normal" }} aria-hidden="true">{icon}</i>{a.severity}</span></td>
                <td className="num" title={a.ts}>{ago(Date.parse(a.ts))}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
