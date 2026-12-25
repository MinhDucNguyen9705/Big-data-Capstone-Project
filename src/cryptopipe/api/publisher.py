"""Kafka raw.trades -> newest price per symbol and exchange -> Redis channel, a few times per second.

Run: `python -m cryptopipe.api.publisher`. It starts at the newest offset and commits nothing: only the present
matters, and the durable latest price is stream_ohlcv's Cassandra table.
"""

from __future__ import annotations

import json
import signal
import time
from typing import Any

from cryptopipe.api.live import CHANNEL
from cryptopipe.api.messages import make_decoder
from cryptopipe.api.settings import ApiSettings
from cryptopipe.common.logging import get_logger, setup_logging
from cryptopipe.config import Settings

LOG = get_logger(__name__)
RAW_TRADES = "raw.trades"  # contracts.TOPIC_RAW_TRADES


class Newest:
    """Newest trade per (symbol, exchange) since the last `take`. Out-of-order trades never move a price back."""

    def __init__(self) -> None:
        self._seen: dict[tuple[str, str], int] = {}
        self._pending: dict[tuple[str, str], dict[str, Any]] = {}

    def add(self, trade: dict[str, Any]) -> None:
        key = (trade["symbol"], trade["exchange"])
        if trade["event_ts"] < self._seen.get(key, 0):
            return
        self._seen[key] = trade["event_ts"]
        self._pending[key] = {
            "symbol": key[0], "exchange": key[1], "price": trade["price"], "ts": trade["event_ts"],
        }  # fmt: skip

    def take(self) -> list[dict[str, Any]]:
        out, self._pending = list(self._pending.values()), {}
        return out


def main() -> int:
    from confluent_kafka import Consumer
    from redis import Redis
    from redis.exceptions import RedisError

    setup_logging()
    settings, api = Settings(), ApiSettings()
    if not api.redis_url:
        LOG.error("publisher_needs_redis")
        return 1
    redis = Redis.from_url(api.redis_url, socket_timeout=2, socket_connect_timeout=2)
    consumer = Consumer(
        {
            **settings.kafka_client_config(),
            "group.id": "crypto-api-publisher",
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([RAW_TRADES])
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    decode, newest = make_decoder(settings.schema_registry_url), Newest()
    period, next_send, bad = 1 / api.publish_per_second, 0.0, 0
    try:
        while running:
            for message in consumer.consume(500, timeout=0.05):
                if message.error():
                    LOG.warning("kafka_error", extra={"error": str(message.error())})
                    continue
                try:
                    newest.add(decode(message.value()))
                except (ValueError, KeyError, TypeError):  # malformed input is stream_ohlcv's job to quarantine
                    bad += 1
            if time.monotonic() < next_send:
                continue
            next_send = time.monotonic() + period
            if prices := newest.take():
                try:
                    redis.publish(CHANNEL, json.dumps(prices))
                except (RedisError, OSError) as exc:
                    LOG.warning("publish_failed", extra={"error": str(exc)})
                    time.sleep(1)
    finally:
        consumer.close()
        LOG.info("publisher_stopped", extra={"malformed": bad})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
