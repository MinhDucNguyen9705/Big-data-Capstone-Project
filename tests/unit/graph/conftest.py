# Owner: B | Task: B3
from __future__ import annotations

import pytest

from cryptopipe import contracts
from cryptopipe.graph import graphframes_on_classpath


@pytest.fixture(scope="session")
def gspark(spark):
    """The shared session, when it has the GraphFrames jar (tests/conftest.py adds it); otherwise skip."""
    if not graphframes_on_classpath(spark):
        pytest.skip("GraphFrames jar not on the test classpath (offline, or CRYPTO_TEST_GRAPHFRAMES=0)")
    return spark


def gold_fixture(spark, fixtures_dir, name):
    t = contracts.GOLD_TABLES[name]
    return spark.read.schema(t.schema).json(str(fixtures_dir / t.fixture))


@pytest.fixture(scope="session")
def spread(gspark, fixtures_dir):
    return gold_fixture(gspark, fixtures_dir, "spread_1m").cache()


@pytest.fixture(scope="session")
def correlations(gspark, fixtures_dir):
    return gold_fixture(gspark, fixtures_dir, "correlations").cache()
