# Owner: B | Task: B3
"""GraphFrames on the gold layer: the market graph (PageRank, triangular arbitrage by motif finding) and the
correlation graph (connected components). Job: `cryptopipe.jobs.batch_graph`.

The GraphFrames jar is baked into cryptopipe-spark (docker/spark/jars.txt); local sessions fetch the same version
with `spark.jars.packages`. Keep GRAPHFRAMES_PACKAGE, jars.txt and the `graphframes-py` pin in pyproject.toml equal
(tests/unit/graph/test_graph_job.py checks it).
"""

GRAPHFRAMES_VERSION = "0.12.3"
GRAPHFRAMES_PACKAGE = f"io.graphframes:graphframes-spark3_2.12:{GRAPHFRAMES_VERSION}"


def graphframes_on_classpath(spark) -> bool:
    """True when the JVM of `spark` can load org.graphframes.GraphFrame (the jar is on the classpath)."""
    from py4j.java_gateway import JavaClass

    try:
        return isinstance(spark._jvm.org.graphframes.GraphFrame, JavaClass)
    except Exception:  # noqa: BLE001
        return False
