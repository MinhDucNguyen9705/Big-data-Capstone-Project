"""Lake tables behind one API, stored as plain Parquet folders or as Iceberg tables.

`CRYPTO_LAKE_FORMAT` picks the storage:

* `parquet` (default: tests, `--local`, the demo): `<lake root>/<rel>` partitioned by `date`, dynamic overwrite.
* `iceberg` (the cluster): the tables in `contracts.ICEBERG_TABLES` live in the Spark catalog
  `CRYPTO_ICEBERG_CATALOG` (configured in conf/spark-defaults.conf, backed by the Hive Metastore). Every write is
  one atomic snapshot, and Trino reads the same tables.

Jobs name a table by its contract path (`contracts.LAKE_SILVER_TRADES`) and never see the difference. A run with a
`--lake-root` other than the configured one always uses Parquet there, so experiments cannot touch the shared tables.
In both formats `date` reads back as DATE: Spark infers it from Parquet folder names, Iceberg stores it.
"""

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, StructField, StructType

from cryptopipe import contracts

if TYPE_CHECKING:
    from pyspark.sql.streaming import DataStreamWriter

DATE = contracts.PARTITION_DATE

TABLE_PROPERTIES = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
    # A read task takes whole row groups. With the 128 MB default a day of trades is one task, however many cores wait.
    "write.parquet.row-group-size-bytes": str(32 * 1024 * 1024),
    "read.split.target-size": str(32 * 1024 * 1024),
    # stream_bronze commits every minute: without this each commit leaves one more metadata.json behind for ever.
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "50",
}


def _settings():
    from cryptopipe.config import Settings

    return Settings()


def lake_path(root: str, *parts: str) -> str:
    return "/".join([root, *(p.strip("/") for p in parts)])


def is_iceberg(root: str, rel: str) -> bool:
    cfg = _settings()
    return cfg.lake_format == "iceberg" and rel in contracts.ICEBERG_TABLES and root.rstrip("/") == cfg.lake_root


def table_id(rel: str) -> str:
    """`silver/trades` -> `lake.silver.trades` (catalog from the settings)."""
    return f"{_settings().iceberg_catalog}.{contracts.ICEBERG_TABLES[rel].name}"


def describe(root: str, rel: str) -> str:
    """What to print for a table: its Iceberg name or its folder."""
    return table_id(rel) if is_iceberg(root, rel) else lake_path(root, rel)


# ---- filters. Compare `date` with DATE literals: a cast on the column (`cast(date as string)`) hides the partition
# from Iceberg, which then opens every file of the table.


def date_in(dates: list[str]) -> Column:
    return F.col(DATE).isin([date.fromisoformat(d) for d in dates])


def date_between(first: str, last: str) -> Column:
    return F.col(DATE).between(date.fromisoformat(first), date.fromisoformat(last))


# ---- read


def read_table(spark: SparkSession, root: str, rel: str) -> DataFrame | None:
    """The table, or None when it does not exist (Parquet: or holds no data) yet."""
    if is_iceberg(root, rel):
        name = table_id(rel)
        return spark.table(name) if spark.catalog.tableExists(name) else None
    from cryptopipe.jobs._batch import read_parquet_if_exists

    return read_parquet_if_exists(spark, lake_path(root, rel))


def require_table(spark: SparkSession, root: str, rel: str) -> DataFrame:
    df = read_table(spark, root, rel)
    if df is None:
        raise FileNotFoundError(f"lake table {describe(root, rel)} does not exist or is empty")
    return df


def table_size(spark: SparkSession, root: str, rel: str) -> tuple[int, int] | None:
    """(bytes, data files) of the current version of the table; None if it does not exist."""
    if is_iceberg(root, rel):
        if read_table(spark, root, rel) is None:
            return None
        row = spark.table(f"{table_id(rel)}.files").agg(F.sum("file_size_in_bytes"), F.count("*")).first()
        return int(row[0] or 0), int(row[1])
    from cryptopipe.jobs._batch import path_size

    size = path_size(spark, lake_path(root, rel))
    return (size.bytes, size.files) if size else None


# ---- write


def _with_date_type(df: DataFrame) -> DataFrame:
    return df.withColumn(DATE, F.col(DATE).cast("date"))


def _sql_properties(properties: dict[str, str]) -> str:
    return ", ".join(f"'{k}'='{v}'" for k, v in properties.items())


def _table_properties(spec: contracts.IcebergTable) -> dict[str, str]:
    # `none`: the job already lays its rows out (batch_silver), Iceberg must not shuffle them again. `hash`: cluster
    # by date, so a write leaves one file per date instead of one per task and date. Without this property a table
    # with a sort order is range-partitioned on every write.
    return {**TABLE_PROPERTIES, "write.distribution-mode": "none" if spec.job_distributes else "hash"}


def _location_clause(spark: SparkSession, name: str) -> str:
    """Pin the table under the catalog's warehouse. A Hive database that existed before (`silver`, registered by
    silver.trades_bucketed) has its own location, and the table would silently land there."""
    catalog, db, table = name.split(".")
    conf = f"spark.sql.catalog.{catalog}"
    warehouse = spark.conf.get(f"{conf}.warehouse", "")
    if spark.conf.get(f"{conf}.type", "") != "hive" or not warehouse:
        return ""
    return f" LOCATION '{warehouse.rstrip('/')}/{db}.db/{table}'"


def ensure_table(spark: SparkSession, rel: str, schema: StructType) -> str:
    """Create the Iceberg table if needed; on an existing one, bring its properties up to date and add columns that
    `schema` has and the table lacks (a new tracked symbol adds a column to close_matrix_1h). Returns its name."""
    spec = contracts.ICEBERG_TABLES[rel]
    name = table_id(rel)
    properties = _table_properties(spec)
    fields = [StructField(f.name, DateType() if f.name == DATE else f.dataType) for f in schema.fields]
    if not spark.catalog.tableExists(name):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {name.rsplit('.', 1)[0]}")
        columns = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in fields)
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {name} ({columns}) USING iceberg PARTITIONED BY ({DATE})"
            f"{_location_clause(spark, name)} TBLPROPERTIES ({_sql_properties(properties)})"
        )
        if spec.sort_by:
            spark.sql(f"ALTER TABLE {name} WRITE LOCALLY ORDERED BY {', '.join(spec.sort_by)}")
            # Last word on the distribution: the statement above may change it.
            spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ({_sql_properties(properties)})")
        return name
    current = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {name}").collect()}
    changed = {k: v for k, v in properties.items() if k != "format-version" and current.get(k) != v}
    if changed:
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ({_sql_properties(changed)})")
    known = set(spark.table(name).columns)
    added = [f"`{f.name}` {f.dataType.simpleString()}" for f in fields if f.name not in known]
    if added:
        spark.sql(f"ALTER TABLE {name} ADD COLUMNS ({', '.join(added)})")
    return name


def overwrite_dates(df: DataFrame, root: str, rel: str, dates: list[str] | None = None) -> None:
    """Replace whole `date` partitions with `df`, so a rerun replaces and never duplicates.

    Without `dates`: the dates present in `df`. With `dates`: exactly those days, also the ones `df` has no rows for
    (their old rows go away); `df` must not hold other days.
    """
    if is_iceberg(root, rel):
        writer = _with_date_type(df).writeTo(ensure_table(df.sparkSession, rel, df.schema))
        if dates:
            writer.overwrite(date_in(dates))
        else:
            writer.overwritePartitions()
        return
    path = lake_path(root, rel)
    if dates:
        for day in sorted(dates):
            df.filter(F.col(DATE).cast("string") == day).drop(DATE).write.mode("overwrite").parquet(
                lake_path(path, f"{DATE}={day}")
            )
    else:
        df.write.mode("overwrite").partitionBy(DATE).parquet(path)


def iceberg_stream_writer(df: DataFrame, rel: str) -> DataStreamWriter:
    """Append sink; start it with `.toTable(table_id(rel))`. Exactly once: the query id and epoch are stored in the
    snapshot, so a batch retried after a crash is not committed twice."""
    ensure_table(df.sparkSession, rel, df.schema)
    return _with_date_type(df).writeStream.format("iceberg").option("fanout-enabled", "true")
