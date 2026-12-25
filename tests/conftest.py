"""Shared pytest fixtures. `spark` is one local SparkSession for the whole test run."""

from __future__ import annotations

import importlib.util
import os
import re
import subprocess
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="session")
def fixtures_dir() -> Path:
    return FIXTURES


def java_major() -> int:
    """Major version of the Java that PySpark will start (JAVA_HOME, else PATH); 0 if there is none."""
    home = os.environ.get("JAVA_HOME")
    java = str(Path(home) / "bin" / "java") if home else "java"
    try:
        text = subprocess.run([java, "-version"], capture_output=True, text=True, timeout=30).stderr
    except OSError:
        return 0
    found = re.search(r'version "(?:1\.)?(\d+)', text)
    return int(found.group(1)) if found else 0


def iceberg_package() -> str:
    """The version baked into the Spark image, so tests and cluster cannot drift apart."""
    lines = (Path(__file__).parents[1] / "docker/spark/jars.txt").read_text(encoding="utf-8").splitlines()
    return next(line.strip() for line in lines if line.startswith("org.apache.iceberg:"))


@pytest.fixture(scope="session")
def spark():
    from cryptopipe.common.spark import get_spark

    # One partition for DataFrames built from Python lists: on Windows every partition spawns a Python worker
    # (~1 s each), which dominated test time. Shuffles keep the default 4 partitions.
    conf = {"spark.default.parallelism": "1"}
    packages = []
    if java_major() >= 11:  # Iceberg's minimum; without it tests/unit/common/test_lake_iceberg.py skips
        packages.append(iceberg_package())
        conf["spark.sql.extensions"] = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    # GraphFrames jar for the B3 tests (tests/unit/graph), fetched once into ~/.ivy2. CRYPTO_TEST_GRAPHFRAMES=0, or
    # no network on a cold cache, starts the session without it; the graph tests then skip.
    if os.environ.get("CRYPTO_TEST_GRAPHFRAMES", "1") != "0" and importlib.util.find_spec("graphframes"):
        from cryptopipe.graph import GRAPHFRAMES_PACKAGE

        packages.append(GRAPHFRAMES_PACKAGE)
    if packages:
        try:
            session = get_spark(
                "cryptopipe-tests", local=True, conf={**conf, "spark.jars.packages": ",".join(packages)}
            )
        except Exception:  # noqa: BLE001  (dependency resolution failed: run everything else)
            conf.pop("spark.sql.extensions", None)
            session = get_spark("cryptopipe-tests", local=True, conf=conf)
    else:
        session = get_spark("cryptopipe-tests", local=True, conf=conf)
    yield session
    session.stop()
