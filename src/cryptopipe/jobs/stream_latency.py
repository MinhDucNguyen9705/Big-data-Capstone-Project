# Owner: C | C6-C8
"""Independent candle oracle and monotonic-clock observations for isolated replay."""

import json
import logging
import math
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime

from cryptopipe import contracts
from cryptopipe.ingest.replay import replay
from cryptopipe.jobs.stream_metrics import end_offsets, metrics, offset_lag

LOG = logging.getLogger(__name__)


@dataclass
class Candle:
    symbol: str
    minute: int
    first: tuple = ()
    last: tuple = ()
    high: float = -math.inf
    low: float = math.inf
    volume: float = 0
    quote: float = 0
    count: int = 0
    ordinal: int = 0
    sent_at: float | None = None
    seconds: float | None = None
    observed_at: float | None = None

    def add(self, trade, ordinal):
        price, qty = trade["price"], trade["qty"]
        order = (trade["event_ts"], trade["trade_id"], price)
        self.first = min(self.first, order) if self.first else order
        self.last = max(self.last, order)
        self.high = max(self.high, price)
        self.low = min(self.low, price)
        self.volume += qty
        self.quote += price * qty
        self.count += 1
        self.ordinal = ordinal

    def observe(self, row, now):
        if row is None or self.sent_at is None or self.seconds is not None or row.trades != self.count:
            return
        expected = (self.first[2], self.high, self.low, self.last[2], self.volume, self.quote, self.quote / self.volume)
        actual = (row.open, row.high, row.low, row.close, row.volume, row.quote_volume, row.vwap)
        if all(
            a is not None and math.isclose(a, b, abs_tol=1e-8, rel_tol=1e-8)
            for a, b in zip(actual, expected, strict=True)
        ):
            self.observed_at = now
            self.seconds = now - self.sent_at

    def key(self):
        instant = datetime.fromtimestamp(self.minute / 1000, tz=UTC)
        return self.symbol, instant.date(), instant, "binance"


class Reference:
    """Preflight a sorted, unique archive without retaining a trade-level copy.

    Keep a bounded suffix of completed minutes plus one open minute per symbol.
    """

    def __init__(self, limit):
        self.finished = deque(maxlen=limit)
        self.current = {}
        self.last_ts = -1
        self.count = 0

    def produce(self, topic, *, key, value):
        if topic != contracts.TOPIC_RAW_TRADES.name:
            raise ValueError("Invalid row in benchmark input")
        trade = json.loads(value)
        ts = trade["event_ts"]
        if ts < self.last_ts:
            raise ValueError("Replay phases must be in event-time order")
        self.last_ts = ts
        self.count += 1
        minute = ts - ts % 60000
        prior = self.current.get(key)
        if prior is None or prior.minute != minute:
            if prior is not None:
                self.finished.append(prior)
            self.current[key] = Candle(key, minute)
        self.current[key].add(trade, self.count)

    def poll(self, timeout):
        pass

    def flush(self):
        pass

    def samples(self):
        return sorted([*self.finished, *self.current.values()], key=lambda c: c.ordinal)[-self.finished.maxlen :]


def percentile(values, fraction):
    return sorted(values)[math.ceil(fraction * len(values)) - 1] if values else None


def visibility(samples):
    times = [c.seconds for c in samples if c.seconds is not None]
    return dict(
        expected=len(samples),
        matched=len(times),
        timeouts=len(samples) - len(times),
        p50_s=percentile(times, 0.50),
        p95_s=percentile(times, 0.95),
        p99_s=percentile(times, 0.99) if len(times) >= 1000 else None,
        samples=[dict(symbol=c.symbol, minute_ms=c.minute, trades=c.count, seconds=c.seconds) for c in samples],
    )


@dataclass
class Progress:
    partitions: int
    last: dict = field(default_factory=dict)
    records: list = field(default_factory=list)
    consumed: dict = field(default_factory=dict)
    complete: bool = True

    def update(self, query, started):
        if not query.isActive:
            raise query.exception() or RuntimeError(f"{query.name} stopped early")
        identity = str(query.id)
        for p in query.recentProgress:
            number = p["batchId"]
            if number <= self.last.get(identity, -1) or "addBatch" not in p.get("durationMs", {}):
                continue
            if number != self.last.get(identity, -1) + 1:
                self.complete = False
            self.last[identity] = number
            lag = offset_lag(p)
            if query.name == "stream_ohlcv_dedupe":
                self.consumed.update(end_offsets(p))
            ops = p.get("stateOperators", [])
            self.records.append(
                dict(
                    query=query.name,
                    batch=number,
                    observed_s=time.monotonic() - started,
                    trigger_ms=p["durationMs"].get("triggerExecution"),
                    input_rows=p["numInputRows"],
                    lag=sum(lag.values()) if len(lag) == self.partitions else None,
                    lag_by_partition={part: n for (_, part), n in lag.items()},
                    state_bytes=sum(s.get("memoryUsedBytes", 0) for s in ops),
                    operator_drops=sum(s.get("numRowsDroppedByWatermark", 0) for s in ops),
                )
            )
            try:
                metrics.record(query.name, p)
            except Exception:
                LOG.warning("metrics export failed", exc_info=True)


def play(phases, producer):
    results = []
    for path, speed in phases:
        start = time.monotonic()
        n = replay(path, producer, speed=speed)
        end = time.monotonic()
        results.append(dict(speed=speed, sent=n, seconds=end - start, rows_s=n / (end - start)))
    return results, end


def monitor(queries, producer, phases, samples, lookup, partitions, trigger_s, timeout, poll):
    progress = Progress(partitions)
    producer.markers = {c.ordinal: c for c in samples}
    start = time.monotonic()
    drained = None
    last_visible = None
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(play, phases, producer)
        while True:
            for query in queries:
                progress.update(query, start)
            for sample in samples:
                if sample.sent_at is not None and sample.seconds is None:
                    row = lookup(sample)
                    sample.observe(row, time.monotonic())
                    if sample.seconds is not None:
                        try:
                            metrics.visibility.observe(sample.seconds)
                        except Exception:
                            LOG.warning("visibility metrics export failed", exc_info=True)
            if future.done():
                phases_result, sent_at = future.result()
                now = time.monotonic()
                if (
                    drained is None
                    and producer.ends
                    and all(progress.consumed.get(k) == v for k, v in producer.ends.items())
                ):
                    drained = now - sent_at
                if last_visible is None and all(c.observed_at is not None for c in samples):
                    last_visible = max(0.0, max(c.observed_at for c in samples) - sent_at)
                # Let downstream sinks finish an active commit before stopping their queries.
                if (
                    drained is not None
                    and last_visible is not None
                    and not any(
                        status["isTriggerActive"] or status["isDataAvailable"] for status in (q.status for q in queries)
                    )
                ):
                    break
                if now - sent_at >= timeout:
                    break
            time.sleep(poll)
    result = visibility(samples)
    try:
        metrics.timeouts.inc(result["timeouts"])
    except Exception:
        LOG.warning("visibility metrics export failed", exc_info=True)
    records = progress.records
    durations = [r["trigger_ms"] for r in records if r["trigger_ms"] is not None]
    result.update(
        phases=phases_result,
        poll_s=poll,
        timeout_s=timeout,
        offset_drain_s=drained,
        final_sample_after_publish_s=last_visible,
        observation_s=now - start,
        progress_complete=progress.complete,
        progress=records,
        peak_offset_lag=max(
            (r["lag"] for r in records if r["query"] == "stream_ohlcv_dedupe" and r["lag"] is not None), default=None
        ),
        overrun_ratio=sum(d > trigger_s * 1000 for d in durations) / len(durations) if durations else None,
    )
    return result
