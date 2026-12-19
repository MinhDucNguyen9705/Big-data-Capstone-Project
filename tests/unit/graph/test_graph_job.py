# Owner: B | Task: B3
import re
from pathlib import Path

import pytest

from cryptopipe import contracts
from cryptopipe.graph import GRAPHFRAMES_PACKAGE, GRAPHFRAMES_VERSION
from cryptopipe.jobs import batch_graph

ROOT = Path(__file__).resolve().parents[3]


def test_graphframes_versions_match_the_image_and_the_python_pin():
    jars = (ROOT / "docker/spark/jars.txt").read_text()
    assert GRAPHFRAMES_PACKAGE in jars
    assert re.search(rf'"graphframes-py=={re.escape(GRAPHFRAMES_VERSION)}"', (ROOT / "pyproject.toml").read_text())


@pytest.fixture(scope="module")
def lake(spread, correlations, tmp_path_factory):
    root = tmp_path_factory.mktemp("lake")
    for name, df in (("spread_1m", spread), ("correlations", correlations)):
        df.write.mode("overwrite").partitionBy("date").parquet(f"{root}/{contracts.GOLD_TABLES[name].path}")
    return root


def _run(spark, root, *args):
    parsed = batch_graph.build_parser().parse_args(["--local", "--lake-root", str(root), *args])
    return batch_graph.run(spark, f"file://{root}", parsed)


def _gold(spark, root, name):
    t = contracts.GOLD_TABLES[name]
    return spark.read.schema(t.schema).parquet(f"file://{root}/{t.path}")


def test_all_stages(gspark, lake, spread, correlations):
    s = _run(gspark, lake, "--recent-days", "5")
    assert s["pagerank"]["rows"] > 0 and s["components"]["rows"] > 0
    assert s["arbitrage"]["rows"] == 2 * spread.count()
    assert s["arbitrage"]["net_positive"] <= s["arbitrage"]["gross_positive"]
    assert _gold(gspark, lake, "graph_components").count() == s["components"]["rows"]
    # rerun: dynamic partition overwrite, no duplicates
    _run(gspark, lake, "--recent-days", "5")
    cycles = _gold(gspark, lake, "arbitrage_cycles")
    assert cycles.count() == 2 * spread.count()
    assert cycles.groupBy("ts", "exchange", "path").count().filter("count > 1").count() == 0


def test_dates_and_min_gross(gspark, lake, correlations):
    day = sorted(r.date for r in correlations.select("date").distinct().collect())[0]
    s = _run(gspark, lake, "--stage", "components", "--dates", day)
    assert s["components"]["dates"] == [day]
    s = _run(gspark, lake, "--stage", "arbitrage", "--min-gross-bps", "1e9")
    assert s["arbitrage"]["rows"] == 0


def test_missing_input_skips_only_that_stage(gspark, lake, tmp_path):
    import shutil

    shutil.copytree(lake / contracts.LAKE_GOLD_CORRELATIONS, tmp_path / contracts.LAKE_GOLD_CORRELATIONS)
    s = _run(gspark, tmp_path)
    assert s["pagerank"] == {"skipped": "gold/spread_1m not ready"}
    assert s["arbitrage"] == {"skipped": "gold/spread_1m not ready"}
    assert s["components"]["rows"] > 0
