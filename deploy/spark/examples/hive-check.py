"""Hive Metastore check (owner A, A3). Submitted by deploy/hive/check.sh via hive-check.yaml.

  hive-check.py write    create database `silver`, write a small bucketed table, ANALYZE it (column stats)
  hive-check.py verify   in a NEW Spark application: the table, its bucketing and its statistics come back
                         from the metastore (proves the catalog is persistent, not Spark's in-memory one)

The table is scratch space of this check only (not a contract table): silver.platform_hive_check.
Plain PySpark on purpose (no cryptopipe imports), like hdfs-check.py.
"""

from __future__ import annotations

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DB = "silver"
TABLE = f"{DB}.platform_hive_check"
SYMBOLS = ["BTC-USDT", "ETH-USDT", "BNB-USDT", "SOL-USDT", "XRP-USDT", "ADA-USDT", "DOGE-USDT", "AVAX-USDT"]


def describe(spark: SparkSession) -> dict[str, str]:
    rows = spark.sql(f"DESCRIBE TABLE EXTENDED {TABLE}").collect()
    info = {r.col_name.strip(): (r.data_type or "").strip() for r in rows if r.col_name}
    for key in ("Catalog", "Database", "Table", "Provider", "Location", "Num Buckets", "Bucket Columns", "Statistics"):
        print(f"PLATFORM CHECK  {key:<15} {info.get(key, '-')}")
    return info


def column_stats(spark: SparkSession, column: str) -> dict[str, str]:
    rows = spark.sql(f"DESCRIBE TABLE EXTENDED {TABLE} {column}").collect()
    stats = {r.info_name: r.info_value for r in rows}
    print(f"PLATFORM CHECK  column {column}: " + ", ".join(f"{k}={v}" for k, v in stats.items()))
    return stats


def write(spark: SparkSession) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    df = (
        spark.range(0, 80_000)
        .withColumn("symbol", F.element_at(F.array(*[F.lit(s) for s in SYMBOLS]), (F.col("id") % 8 + 1).cast("int")))
        .withColumn("price", F.round(F.rand(seed=7) * 1000, 2))
        .withColumn("qty", F.round(F.rand(seed=11) * 5, 4))
    )
    df.write.mode("overwrite").bucketBy(8, "symbol").sortBy("symbol").format("parquet").saveAsTable(TABLE)
    spark.sql(f"ANALYZE TABLE {TABLE} COMPUTE STATISTICS FOR ALL COLUMNS")
    print(f"PLATFORM CHECK  wrote and analyzed {TABLE}")
    describe(spark)


def verify(spark: SparkSession) -> None:
    tables = [t.name for t in spark.catalog.listTables(DB)]
    if "platform_hive_check" not in tables:
        raise SystemExit(f"PLATFORM CHECK FAILED: {TABLE} not in the catalog (tables in {DB}: {tables})")
    info = describe(spark)
    problems = []
    if info.get("Num Buckets") != "8":
        problems.append(f"Num Buckets={info.get('Num Buckets')!r}, expected 8")
    if "rows" not in info.get("Statistics", ""):
        problems.append(f"no table statistics (Statistics={info.get('Statistics')!r})")
    stats = column_stats(spark, "price")
    if stats.get("distinct_count") in (None, "NULL"):
        problems.append("no column statistics for price (ANALYZE ... FOR ALL COLUMNS not persisted)")
    count = spark.table(TABLE).count()
    print(f"PLATFORM CHECK  rows {count}")
    if count != 80_000:
        problems.append(f"row count {count}, expected 80000")
    if problems:
        raise SystemExit("PLATFORM CHECK FAILED: " + "; ".join(problems))
    print(f"PLATFORM CHECK OK: {TABLE} persisted with bucketing and statistics")


def main(argv: list[str]) -> None:
    mode = argv[0] if argv else "write"
    spark = SparkSession.builder.appName(f"platform-hive-check-{mode}").enableHiveSupport().getOrCreate()
    print(
        f"PLATFORM CHECK  catalog={spark.conf.get('spark.sql.catalogImplementation')} "
        f"metastore={spark.conf.get('spark.hadoop.hive.metastore.uris', '-')}"
    )
    {"write": write, "verify": verify}[mode](spark)
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
