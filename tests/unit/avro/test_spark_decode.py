"""A topic holding legacy JSON, v1 and v2 Avro values decodes to JSON and parses with C's parse_trades."""

from pyspark.sql.types import BinaryType, StructField, StructType

from cryptopipe import contracts
from cryptopipe.avro import codec
from cryptopipe.avro.schemas import load_avsc
from cryptopipe.avro.spark import decode_kafka_values
from cryptopipe.transforms.normalize import parse_trades

from .conftest import SAMPLES, trades_v2

TOPIC = contracts.TOPIC_RAW_TRADES.name


class _Settings:
    schema_registry_url = ""


def test_mixed_topic_decodes_and_parses(spark):
    v1, v2 = load_avsc(TOPIC), trades_v2()
    base = SAMPLES[TOPIC]
    rows = [
        base.model_copy(update={"trade_id": "1", "price": 100.0}).to_json().encode(),  # before the switch
        codec.encode(1, codec.parse(v1), base.model_copy(update={"trade_id": "2", "price": 200.0}).model_dump()),
        codec.encode(
            2,
            codec.parse(v2),
            {**base.model_copy(update={"trade_id": "3", "price": 300.0}).model_dump(), "raw_symbol": "x"},
        ),
        b"\x00\x00\x00\x00\x09broken",  # unknown id, no registry: kept as text, parsed as malformed
    ]
    df = spark.createDataFrame([(r,) for r in rows], StructType([StructField("value", BinaryType())]))
    decoded = decode_kafka_values(df, TOPIC, _Settings(), writers={1: v1, 2: v2})
    trades = parse_trades(decoded).orderBy("trade_id").collect()
    assert [(t.trade_id, t.price) for t in trades if t.trade_id] == [("1", 100.0), ("2", 200.0), ("3", 300.0)]
    assert sum(t.trade_id is None for t in trades) == 1
    assert all(t.symbol == "BTC-USDT" for t in trades if t.trade_id)
