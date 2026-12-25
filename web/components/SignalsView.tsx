"use client";
import { useState } from "react";
import { useApi, type Alert, type Mover, type Prediction } from "@/lib/api";
import { ago, utc } from "@/lib/format";
import { AlertTable } from "./AlertTable";
import { CoinLink, Delta, Placeholder, Segmented } from "./ui";

export function SignalsView() {
  const [board, setBoard] = useState<"5m" | "1h">("1h");
  const alerts = useApi<Alert[]>("signals/alerts?limit=50", 15000);
  const movers = useApi<Mover[]>(`signals/movers?board=${board}`, 15000);
  const predictions = useApi<Prediction[]>("signals/predictions");
  const list = movers.data ?? movers.stale ?? [];
  const known = predictions.data?.filter((p) => p.accuracy != null && p.baseline != null) ?? [];
  const useful = known.filter((p) => p.accuracy! > p.baseline!).length;
  return (
    <>
      <h1>Signals</h1>
      <div className="two">
        <section className="card">
          <header><h2>Alerts</h2><span className="sub">Today and yesterday, newest first</span></header>
          {alerts.data?.length ? <div style={{ maxHeight: 460, overflowY: "auto" }}><AlertTable alerts={alerts.data} /></div> : <Placeholder error={alerts.error} loading={!alerts.data}>No alerts yet.</Placeholder>}
        </section>
        <section className="card">
          <header>
            <h2>Top movers</h2>
            <Segmented label="Look-back" value={board} onChange={setBoard} options={[["5m", "5 minutes"], ["1h", "1 hour"]]} />
          </header>
          {list.length ? (
            <div className={`scroll ${movers.data ? "" : "dim"}`}>
              <table>
                <thead><tr><th>#</th><th>Coin</th><th className="num">Change</th></tr></thead>
                <tbody>{list.map((m) => <tr key={m.rank}><td>{m.rank}</td><td><CoinLink symbol={m.symbol} /></td><td className="num"><Delta value={m.change_pct} /></td></tr>)}</tbody>
              </table>
              <p className="sub">Updated {ago(Date.parse(list[0]!.updated_at))}</p>
            </div>
          ) : <Placeholder error={movers.error} loading={!movers.data}>No ranking yet: it needs {board === "1h" ? "an hour" : "five minutes"} of live trades.</Placeholder>}
        </section>
      </div>
      <section className="card">
        <header><h2>Next-hour predictions</h2><span className="sub">From the nightly model. A class project, not trading advice.</span></header>
        {predictions.data?.length ? (
          <>
            {known.length > 0 && (
              <p className={`note ${useful > known.length / 2 ? "" : "warn"}`}>
                The model beats a simple guess for {useful} of {known.length} coins. The simple guess always picks the direction that was more common.
              </p>
            )}
            <div className="scroll">
              <table>
                <thead><tr><th>Coin</th><th>For the hour from</th><th className="num">Chance of rising</th><th className="num">Right so far</th><th className="num">Simple guess</th><th className="num hide-s">Hours checked</th></tr></thead>
                <tbody>
                  {predictions.data.map((p) => (
                    <tr key={p.symbol}>
                      <td><CoinLink symbol={p.symbol} /></td><td>{utc(p.target_ts)}</td>
                      <td className="num">{(100 * p.prob_up).toFixed(1)}%</td>
                      <td className="num">{p.accuracy == null ? "–" : `${(100 * p.accuracy).toFixed(1)}%`}</td>
                      <td className="num">{p.baseline == null ? "–" : `${(100 * p.baseline).toFixed(1)}%`}</td>
                      <td className="num hide-s">{p.n_known.toLocaleString("en-US")}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </>
        ) : <Placeholder error={predictions.error} loading={!predictions.data}>No predictions yet: the nightly ML job has not published any.</Placeholder>}
      </section>
    </>
  );
}
