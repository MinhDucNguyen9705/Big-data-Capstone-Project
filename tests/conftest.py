"""Shared pytest fixtures. `spark` is one local SparkSession for the whole test run."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="session")
def fixtures_dir() -> Path:
    return FIXTURES


@pytest.fixture(scope="session")
def spark():
    from cryptopipe.common.spark import get_spark

    # One partition for DataFrames built from Python lists: on Windows every partition spawns a Python worker
    # (~1 s each), which dominated test time. Shuffles keep the default 4 partitions.
    conf = {"spark.default.parallelism": "1"}
    # GraphFrames jar for the B3 tests (tests/unit/graph), fetched once into ~/.ivy2. CRYPTO_TEST_GRAPHFRAMES=0, or
    # no network on a cold cache, starts the session without it; the graph tests then skip.
    if os.environ.get("CRYPTO_TEST_GRAPHFRAMES", "1") != "0" and importlib.util.find_spec("graphframes"):
        from cryptopipe.graph import GRAPHFRAMES_PACKAGE

        try:
            session = get_spark(
                "cryptopipe-tests", local=True, conf={**conf, "spark.jars.packages": GRAPHFRAMES_PACKAGE}
            )
        except Exception:  # noqa: BLE001  (dependency resolution failed: run everything else)
            session = get_spark("cryptopipe-tests", local=True, conf=conf)
    else:
        session = get_spark("cryptopipe-tests", local=True, conf=conf)
    yield session
    session.stop()
