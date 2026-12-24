"""C5. Run each provider in a separate pytest process for independent JVM measurements."""

import json
import os
import subprocess
import time
from contextlib import suppress
from pathlib import Path

import pytest
from tests.unit.jobs.test_streaming import put
from tests.unit.transforms.test_pipeline_transforms import T, trade

from cryptopipe.jobs.stream_latency import percentile
from cryptopipe.transforms.dedupe import dedupe_trades
from cryptopipe.transforms.normalize import parse_trades
from cryptopipe.transforms.ohlcv import ohlcv_1m

PROVIDER = "spark.sql.streaming.stateStore.providerClass"
SHUFFLE = "spark.sql.shuffle.partitions"


def guard(root: Path, config: dict):
    marker = root / "configuration.json"
    if marker.exists() and json.loads(marker.read_text()) != config:
        raise ValueError("Incompatible recovery configuration")
    if not marker.exists():
        marker.write_text(json.dumps(config))


@pytest.mark.integration
@pytest.mark.parametrize("provider", ["HDFSBackedStateStoreProvider", "RocksDBStateStoreProvider"])
@pytest.mark.parametrize("keys", [100, 5000])
def test_state_recovery(spark, tmp_path, provider, keys):
    session = spark.newSession()
    session.conf.set(PROVIDER, "org.apache.spark.sql.execution.streaming.state." + provider)
    config = {k: session.conf.get(k) for k in (PROVIDER, SHUFFLE)}
    assert config[PROVIDER].endswith(provider)
    source = tmp_path / "events"
    out = (tmp_path / "unique").as_uri()
    state = tmp_path / "checkpoint"
    jvm = session._jvm
    collectors = jvm.java.lang.management.ManagementFactory.getGarbageCollectorMXBeans()

    def gc_ms():
        return sum(max(0, x.getCollectionTime()) for x in collectors)

    rss_samples = []
    disk_samples = []
    # Sample only the opt-in scratch directory of this benchmark, never a shared temp tree.
    scratch = os.environ.get("CRYPTO_SPEED_TEST_SCRATCH")

    def record_resources():
        if scratch and os.environ.get("SPARK_LOCAL_DIRS") == scratch:
            size = 0
            for folder, _, files in os.walk(scratch):
                for name in files:
                    with suppress(FileNotFoundError):
                        size += (Path(folder) / name).stat().st_size
            disk_samples.append(size)
        # The local Spark driver and executor share one JVM. Sample the JVM, not pytest.
        if os.name == "posix":
            pid = jvm.java.lang.management.ManagementFactory.getRuntimeMXBean().getPid()
            rss = subprocess.check_output(["ps", "-o", "rss=", "-p", str(pid)], text=True)
            rss_samples.append(int(rss) * 1024)

    def drain():
        guard(tmp_path, config)
        rows = parse_trades(session.readStream.option("maxFilesPerTrigger", 1).text(source.as_uri()))
        unique = dedupe_trades(rows, streaming=True, watermark="2 minutes")
        query = (
            unique.writeStream.format("parquet")
            .option("checkpointLocation", state.as_uri())
            .trigger(availableNow=True)
            .start(out)
        )
        try:
            deadline = time.monotonic() + 180
            while not query.awaitTermination(0.5):
                record_resources()
                assert time.monotonic() < deadline
            record_resources()
            return query.recentProgress
        finally:
            if query.isActive:
                query.stop()

    for field in config:
        guard(tmp_path, config)
        with pytest.raises(ValueError):
            guard(tmp_path, config | {field: "different"})
    gc_start = gc_ms()
    for i in range(4):
        put(source, i, [trade(trade_id=f"{i}-{j}", event_ts=T + i * 120000) for j in range(keys)])
    batches = drain()
    put(
        source,
        4,
        [
            trade(trade_id="3-0", event_ts=T + 360000),
            trade(trade_id="late", event_ts=T),
            trade(trade_id="fresh", event_ts=T + 360001, price=110.0),
        ],
    )
    start = time.monotonic()
    batches.extend(drain())
    recovery = time.monotonic() - start
    states = [s for p in batches for s in p["stateOperators"]]
    timing = [p["durationMs"]["triggerExecution"] for p in batches if p["numInputRows"]]
    assert any(s["numRowsRemoved"] for s in states)
    assert any(s["numRowsDroppedByWatermark"] for s in states)
    print(
        json.dumps(
            dict(
                provider=provider,
                keys=keys,
                restart_s=recovery,
                gc_ms=gc_ms() - gc_start,
                heap_bytes=jvm.java.lang.management.ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed(),
                state_peak_bytes=max(s["memoryUsedBytes"] for s in states),
                checkpoint_bytes=sum(p.stat().st_size for p in state.rglob("*") if p.is_file()),
                trigger_ms=timing,
                p95_trigger_ms=percentile(timing, 0.95),
                local_disk_sample_max=max(disk_samples, default=None),
                jvm_rss_sample_max=max(rss_samples, default=None),
                state_peak_rows=max(s["numRowsTotal"] for s in states),
            )
        )
    )
    bars = ohlcv_1m(session.read.parquet(out)).orderBy("window_start").collect()
    assert [r.trades for r in bars] == [keys, keys, keys, keys + 1]
    assert bars[-1].close == 110 and bars[-1].volume == keys + 1
