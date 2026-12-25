"""Asset metadata (CoinGecko) and the Fear & Greed index, kept in memory from their compacted Kafka topics.

Both are tiny (one record per coin, one per day), so every API process simply reads them whole and follows them.
"""

from __future__ import annotations

import threading
from typing import Any

from cryptopipe.api.messages import make_decoder
from cryptopipe.common.logging import get_logger
from cryptopipe.config import Settings

LOG = get_logger(__name__)
ASSET_META, FEAR_GREED = "ref.asset_meta", "ref.fear_greed"  # contracts.TOPIC_*: importing them needs pyspark


class ReferenceData:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.assets: dict[str, dict[str, Any]] = {}
        self._fear_greed: dict[str, dict[str, Any]] = {}
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="reference-data", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)

    def apply(self, topic: str, key: str, value: dict[str, Any] | None) -> None:
        target = self.assets if topic == ASSET_META else self._fear_greed
        if value is None:
            target.pop(key, None)
        else:
            target[key] = value

    def fear_greed(self, days: int = 30) -> list[dict[str, Any]]:
        rows = sorted(list(self._fear_greed.values()), key=lambda r: r["ts"])[-days:]
        return [{"ts": r["ts"] // 1000, "value": r["value"], "classification": r["classification"]} for r in rows]

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self._follow()
            except Exception:  # never let the thread die: the pages only lose market caps until Kafka is back
                LOG.exception("reference_data_failed")
                self._stop.wait(10)

    def _follow(self) -> None:
        from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

        decode = make_decoder(self.settings.schema_registry_url)
        conf = {**self.settings.kafka_client_config(), "group.id": "crypto-api-reference", "enable.auto.commit": False}
        consumer = Consumer(conf)
        try:
            partitions = []
            for topic in (ASSET_META, FEAR_GREED):
                meta = consumer.list_topics(topic, timeout=15).topics[topic]
                partitions += [TopicPartition(topic, p, OFFSET_BEGINNING) for p in meta.partitions]
            consumer.assign(partitions)
            while not self._stop.is_set():
                message = consumer.poll(1.0)
                if message is None or message.error():
                    continue
                value = message.value()
                self.apply(message.topic(), message.key().decode(), decode(value) if value else None)
        finally:
            consumer.close()
