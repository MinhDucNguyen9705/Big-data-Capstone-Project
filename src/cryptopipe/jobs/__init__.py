"""Spark jobs: thin `main(argv)` wrappers around `cryptopipe.transforms`. Registry used by `crypto job run`."""

# job name -> (module, owner, task)
JOBS: dict[str, tuple[str, str, str]] = {
    "stream_bronze": ("cryptopipe.jobs.stream_bronze", "C", "A6"),
    "stream_ohlcv": ("cryptopipe.jobs.stream_ohlcv", "C", "A6"),
    "stream_market": ("cryptopipe.jobs.stream_market", "C", "C1"),
    "stream_alerts": ("cryptopipe.jobs.stream_alerts", "C", "C2"),
    "stream_load": ("cryptopipe.jobs.stream_load", "C", "C4"),
    "batch_load_archive": ("cryptopipe.jobs.batch_load_archive", "D", "A6"),
    "batch_silver": ("cryptopipe.jobs.batch_silver", "D", "A6"),
    "batch_analytics": ("cryptopipe.jobs.batch_analytics", "D", "D2-D4"),
    "profile": ("cryptopipe.jobs.profile", "D", "A8"),
    "batch_ml": ("cryptopipe.jobs.batch_ml", "B", "B2"),
    "batch_graph": ("cryptopipe.jobs.batch_graph", "B", "B3"),
    "batch_stats": ("cryptopipe.jobs.batch_stats", "E", "E1"),
    "iceberg_maintenance": ("cryptopipe.jobs.iceberg_maintenance", "D", "A6"),
    "udf_benchmark": ("cryptopipe.jobs.udf_benchmark", "B", "B1"),
}
