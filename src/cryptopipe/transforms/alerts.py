# Owner: C | C2
"""Per-symbol event-time alerts on validated, deduplicated trades."""

from __future__ import annotations

import hashlib
from dataclasses import asdict, dataclass
from statistics import mean

from cryptopipe.schemas import Alert

MINUTE = 60_000


@dataclass(frozen=True)
class Rules:
    # Contract v2 fixture thresholds. Volume uses five complete preceding minutes.
    whale_usd: float = 1_000_000
    volume_ratio: float = 3.0
    move_pct: float = 5.0


@dataclass
class Minute:
    volume: float = 0.0
    first: tuple = ()
    last: tuple = ()
    largest: tuple = ()
    whales: int = 0
    # Business tier (udfs.business.whale_tier, native) of the largest whale trade. A separate field with a default,
    # so state saved before T3 (without it) still loads.
    tier: str = ""

    def add(
        self, ts: int, venue: str, trade_id: str, price: float, qty: float, rules: Rules, tier: str | None = None
    ) -> None:
        tick = (ts, venue, trade_id, price)
        self.first = min(tuple(self.first), tick) if self.first else tick
        self.last = max(tuple(self.last), tick)
        self.volume += qty
        value = price * qty
        if value >= rules.whale_usd:
            self.whales += 1
            candidate = (value, ts, venue, trade_id)
            if not self.largest or candidate > tuple(self.largest):
                self.largest = candidate
                self.tier = tier or ""


class Detector:
    """Keep summaries, never raw trades. Finalize only after the watermark closes a minute."""

    def __init__(self, symbol: str, rules: Rules, saved: dict | None = None):
        self.symbol, self.rules = symbol, rules
        data = saved or {}
        self.pending = {int(t): Minute(**m) for t, m in data.get("pending", {}).items()}
        self.history = {int(t): values for t, values in data.get("history", {}).items()}

    def save(self) -> dict:
        return {"pending": {t: asdict(m) for t, m in self.pending.items()}, "history": self.history}

    def add(self, ts: int, venue: str, trade_id: str, price: float, qty: float, tier: str | None = None) -> None:
        minute = ts // MINUTE * MINUTE
        if minute not in self.pending:
            self.pending[minute] = Minute()
        self.pending[minute].add(ts, venue, trade_id, price, qty, self.rules, tier)

    def _alert(self, kind, ts, value, threshold, window, **details):
        digest = hashlib.sha256(f"{kind}|{self.symbol}|{ts}".encode()).hexdigest()[:24]
        return Alert(
            alert_id=digest,
            symbol=self.symbol,
            type=kind,
            event_ts=ts,
            value=value,
            threshold=threshold,
            severity="critical" if abs(value) >= 2 * threshold else "warning",
            details={"window": window, **details},
        )

    def _finalize(self, start: int, bar: Minute) -> list[Alert]:
        alerts = []
        if bar.whales:
            # One summary per minute. The value remains a single trade's notional.
            amount, ts, venue, trade_id = bar.largest
            alerts.append(
                self._alert(
                    "whale_trade",
                    ts,
                    amount,
                    self.rules.whale_usd,
                    "1m",
                    exchange=venue,
                    trade_id=trade_id,
                    whales=str(bar.whales),
                    burst=str(bar.whales >= 2).lower(),
                    **({"tier": bar.tier} if bar.tier else {}),
                )
            )
        prior = [self.history[t] for t in sorted(self.history) if start - 5 * MINUTE <= t < start]
        if len(prior) == 5:
            baseline = mean(v for v, _ in prior)
            ratio = bar.volume / baseline
            if ratio >= self.rules.volume_ratio:
                alerts.append(
                    self._alert("volume_spike", bar.last[0], ratio, self.rules.volume_ratio, "1m", baseline_minutes="5")
                )
        # Largest signed move to the current close from a previous close within
        # five minutes (or this minute's open). Includes a reversal after a pump.
        close = bar.last[-1]
        reference = max([bar.first[-1], *(p for _, p in prior)], key=lambda p: abs(close / p - 1))
        change = 100 * (close - reference) / reference
        if abs(change) >= self.rules.move_pct:
            alerts.append(
                self._alert(
                    "pump_dump",
                    bar.last[0],
                    change,
                    self.rules.move_pct,
                    "5m",
                    direction="up" if change > 0 else "down",
                    reference=str(reference),
                )
            )
        self.history[start] = (bar.volume, close)
        return alerts

    def advance(self, watermark: int) -> list[Alert]:
        alerts = []
        for start in sorted(self.pending):
            if start + MINUTE > watermark:
                break
            alerts.extend(self._finalize(start, self.pending.pop(start)))
            self.history = {t: v for t, v in self.history.items() if t > start - 5 * MINUTE}
        self.history = {t: v for t, v in self.history.items() if t + 6 * MINUTE > watermark}
        return alerts

    def next_timeout(self) -> int | None:
        if self.pending:
            return min(self.pending) + MINUTE
        if self.history:
            return max(self.history) + 6 * MINUTE
        return None


def detect_alerts(trades, watermark: str = "30 seconds", rules: Rules = Rules()):
    """Consume the deduped handoff from stream_ohlcv, with an independent state checkpoint."""
    import json

    import pandas as pd
    from pyspark.sql.streaming.state import GroupStateTimeout

    from cryptopipe.schemas import to_spark_schema

    def update(key, frames, state):
        saved = json.loads(state.get[0]) if state.exists else None
        detector = Detector(str(key[0]), rules, saved)
        clock = state.getCurrentWatermarkMs()
        for pdf in frames:
            for row in pdf.itertuples(index=False):
                if row.event_ts > clock:
                    detector.add(row.event_ts, row.exchange, row.trade_id, row.price, row.qty, row.tier)
        alerts = detector.advance(clock)
        wake = detector.next_timeout()
        if wake is None:
            state.remove()
        else:
            state.update((json.dumps(detector.save(), separators=(",", ":")),))
            state.setTimeoutTimestamp(wake)
        if alerts:
            yield pd.DataFrame.from_records([a.model_dump() for a in alerts])

    from pyspark.sql import functions as F

    from cryptopipe.udfs.business import whale_tier_native

    # B1's benchmark: the native expression is the fastest correct implementation (no Python round trip).
    tier = whale_tier_native(F.col("price"), F.col("qty")).alias("tier")
    return (
        trades.select("symbol", "exchange", "trade_id", "event_ts", "event_time", "price", "qty", tier)
        .withWatermark("event_time", watermark)
        .groupBy("symbol")
        .applyInPandasWithState(
            update,
            outputStructType=to_spark_schema(Alert),
            stateStructType="summaries string",
            outputMode="append",
            timeoutConf=GroupStateTimeout.EventTimeTimeout,
        )
    )
