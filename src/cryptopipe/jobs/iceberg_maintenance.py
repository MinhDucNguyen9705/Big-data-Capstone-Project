"""Nightly upkeep of the Iceberg tables (`contracts.ICEBERG_TABLES`): merge small files, expire old snapshots,
optionally delete orphan files.

* stream_bronze commits every minute, so a day of one topic is up to 1,440 small files until they are merged here.
* Every overwrite keeps the replaced files alive through its old snapshot; expiring snapshots frees them.
* Orphans are files no snapshot ever referenced (tasks that died before the commit).

Safe next to running writers: each step is its own optimistic commit. Run: `crypto job run iceberg_maintenance`.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta

from pyspark.sql import SparkSession

from cryptopipe import contracts
from cryptopipe.common.lake import is_iceberg, table_id
from cryptopipe.common.logging import get_logger
from cryptopipe.jobs._batch import base_parser, human_bytes, lake_root, session, split_csv_arg

LOG = get_logger(__name__)

# stream_bronze recognises a batch it already committed by looking through the snapshots: keep plenty of them.
STREAMED = {contracts.LAKE_BRONZE_TRADES, contracts.LAKE_BRONZE_KLINES}
KEEP_SNAPSHOTS = {True: 100, False: 5}


def _files(spark: SparkSession, name: str) -> tuple[int, int]:
    row = spark.sql(f"SELECT count(*) n, coalesce(sum(file_size_in_bytes), 0) b FROM {name}.files").first()
    return row.n, row.b


def maintain(spark: SparkSession, rel: str, keep_days: float, orphans: bool, min_input_files: int = 5) -> dict:
    name = table_id(rel)
    catalog, table = name.split(".", 1)
    before, _ = _files(spark, name)
    spark.sql(
        f"CALL {catalog}.system.rewrite_data_files(table => '{table}', "
        f"options => map('min-input-files', '{min_input_files}', 'partial-progress.enabled', 'true'))"
    ).collect()
    cutoff = datetime.now(UTC) - timedelta(days=keep_days)
    expired = spark.sql(
        f"CALL {catalog}.system.expire_snapshots(table => '{table}', "
        f"older_than => TIMESTAMP '{cutoff:%Y-%m-%d %H:%M:%S}+00:00', retain_last => {KEEP_SNAPSHOTS[rel in STREAMED]})"
    ).first()
    removed = 0
    if orphans:  # the procedure itself refuses anything younger than 24 h: running writers are safe
        removed = spark.sql(f"CALL {catalog}.system.remove_orphan_files(table => '{table}')").count()
    after, size = _files(spark, name)
    return {
        "table": name,
        "files_before": before,
        "files_after": after,
        "bytes": size,
        "deleted_data_files": expired.deleted_data_files_count,
        "orphans": removed,
    }


def main(argv: list[str] | None = None) -> int:
    parser = base_parser("iceberg_maintenance", "Merge small files, expire snapshots, remove orphan files")
    parser.add_argument("--tables", help="Comma-separated contract paths, e.g. bronze/trades (default: all)")
    parser.add_argument("--keep-days", type=float, default=7, help="Keep snapshots younger than this (default 7)")
    parser.add_argument("--orphans", choices=["yes", "no"], default="no", help="Also delete orphan files (slow)")
    args = parser.parse_args(argv)
    tables = split_csv_arg(args.tables) or list(contracts.ICEBERG_TABLES)
    if unknown := set(tables) - set(contracts.ICEBERG_TABLES):
        parser.error(f"not an Iceberg table: {', '.join(sorted(unknown))}")

    root, start, failed = lake_root(args), time.perf_counter(), []
    if not all(is_iceberg(root, rel) for rel in tables):
        print("iceberg_maintenance: the lake is not in Iceberg format (CRYPTO_LAKE_FORMAT), nothing to do")
        return 0
    spark = session("iceberg_maintenance", args.local)
    for rel in tables:
        if not spark.catalog.tableExists(table_id(rel)):
            continue
        try:
            r = maintain(spark, rel, args.keep_days, args.orphans == "yes")
        except Exception:  # one table must not stop the upkeep of the others; the exit code still reports it
            LOG.exception("iceberg_maintenance_failed", extra={"table": table_id(rel)})
            failed.append(table_id(rel))
            continue
        print(
            f"iceberg_maintenance {r['table']:<32} files {r['files_before']:>6,} -> {r['files_after']:>6,} "
            f"({human_bytes(r['bytes'])}), {r['deleted_data_files']:,} old files deleted, {r['orphans']:,} orphans"
        )
    print(f"iceberg_maintenance: {len(tables)} tables, {time.perf_counter() - start:.1f} s, failed: {failed or 'none'}")
    return 1 if failed else 0


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv[1:]))
