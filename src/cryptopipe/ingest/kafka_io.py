# Owner: B (Ingestion) | Task: A3, B4 | Status: implemented
"""Kafka producer factory, send helpers, the dead-letter queue (`dlq.ingest`) and the producers' Prometheus metrics.

`producer=None` means dry run: `send` prints the JSON to stdout and `send_dlq` logs a warning.
With `CRYPTO_KAFKA_VALUE_FORMAT=avro` (B4) values are Confluent-framed Avro registered in the Schema Registry;
the default stays JSON.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from prometheus_client import Counter, Gauge

from cryptopipe.common.logging import get_logger
from cryptopipe.config import Settings
from cryptopipe.contracts import TOPIC_DLQ, Topic
from cryptopipe.schemas import DlqRecord
from cryptopipe.schemas.common import ContractModel, now_ms

if TYPE_CHECKING:
    from confluent_kafka import KafkaError, Message, Producer

log = get_logger(__name__)

MESSAGES_SENT = Counter("crypto_ingest_messages_sent", "Messages handed to the Kafka producer", ["topic"])
DLQ_SENT = Counter("crypto_ingest_dlq", "Invalid payloads sent to dlq.ingest", ["source"])
DELIVERY_ERRORS = Counter("crypto_ingest_delivery_errors", "Messages Kafka failed to deliver", ["topic"])
RECONNECTS = Counter("crypto_ingest_reconnects", "WebSocket reconnects", ["source", "reason"])
GAP_BACKFILLED = Counter("crypto_ingest_gap_trades_backfilled", "Trades fetched from REST on reconnect", ["source"])
EVENT_LAG = Gauge("crypto_ingest_event_lag_seconds", "ingest_ts - event_ts of the last trade", ["source"])


def make_producer(settings: Settings) -> Producer:
    """Idempotent producer: `enable.idempotence=true`, `acks=all`, `compression.type=zstd`, `linger.ms=50`.

    Connection and security options come from `settings.kafka_client_config()` (A5: SASL_SSL + SCRAM when
    configured, PLAINTEXT otherwise); delivery errors are logged and counted.
    """
    from confluent_kafka import Producer

    return Producer(
        {
            **settings.kafka_client_config(),
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "zstd",
            "linger.ms": 50,
            "error_cb": lambda err: log.error("kafka error", extra={"error": str(err)}),
        }
    )


def _on_delivery(err: KafkaError | None, msg: Message) -> None:
    if err is not None:
        DELIVERY_ERRORS.labels(msg.topic()).inc()
        log.error("delivery failed", extra={"topic": msg.topic(), "error": str(err)})


_serializer = None


def _encode(topic: Topic, model: ContractModel) -> str | bytes:
    """Wire value of a model: JSON text, or Avro bytes when settings.kafka_value_format == "avro"."""
    global _serializer
    from cryptopipe.config import settings

    if settings.kafka_value_format != "avro":
        return model.to_json()
    if _serializer is None:
        from cryptopipe.avro.codec import AvroSerializer
        from cryptopipe.avro.registry import RegistryClient

        _serializer = AvroSerializer(RegistryClient(settings.schema_registry_url))
    return _serializer.serialize(topic, model)


def _produce(producer: Producer, topic: str, value: str | bytes, key: str) -> None:
    try:
        producer.produce(topic, value=value, key=key, on_delivery=_on_delivery)
    except BufferError:  # local queue full: let it drain, then retry once
        producer.poll(1)
        producer.produce(topic, value=value, key=key, on_delivery=_on_delivery)
    producer.poll(0)  # serve delivery callbacks


def send(producer: Producer | None, topic: Topic, model: ContractModel, key: str | None = None) -> None:
    """Produce the model (JSON or Avro, see `_encode`) to `topic.name`. Key defaults to `model.symbol`."""
    if producer is None:
        print(model.to_json(), flush=True)
        return
    _produce(producer, topic.name, _encode(topic, model), key or model.symbol)
    MESSAGES_SENT.labels(topic.name).inc()


def send_dlq(producer: Producer | None, raw: str | bytes, reason: str, source: str) -> None:
    """Wrap an invalid payload in a `DlqRecord` and produce it to `dlq.ingest` (key = `source`)."""
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="replace")
    DLQ_SENT.labels(source).inc()
    if producer is None:
        log.warning("dlq", extra={"source": source, "reason": reason, "raw": raw[:500]})
        return
    record = DlqRecord(source=source, reason=reason, raw=raw, ingest_ts=now_ms())
    _produce(producer, TOPIC_DLQ.name, _encode(TOPIC_DLQ, record), source)
