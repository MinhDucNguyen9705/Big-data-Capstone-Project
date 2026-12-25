"""Phase 0 check (deploy/trino/check.sh): write an Iceberg table through the Hive catalog on HDFS, twice, the way the
batch jobs do. Trino then has to see exactly the second version."""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

TABLE = "lake.platform_check.roundtrip"

spark = SparkSession.builder.appName("platform-iceberg-check").getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.platform_check")
spark.sql(
    f"CREATE TABLE IF NOT EXISTS {TABLE} (symbol string, ts timestamp, price double, date date) "
    "USING iceberg PARTITIONED BY (date) TBLPROPERTIES ('format-version'='2')"
)
rows = spark.range(3000).select(
    F.when(F.col("id") % 2 == 0, "BTC-USDT").otherwise("ETH-USDT").alias("symbol"),
    F.timestamp_seconds(F.lit(1_756_684_800) + F.col("id") * 60).alias("ts"),
    F.col("id").cast("double").alias("price"),
)
rows = rows.withColumn("date", F.to_date("ts"))
rows.writeTo(TABLE).overwritePartitions()
rows.withColumn("price", F.col("price") + 1).writeTo(TABLE).overwritePartitions()
rows_seen, total, days = spark.table(TABLE).agg(F.count("*"), F.sum("price"), F.countDistinct("date")).first()
print(f"ICEBERG CHECK rows={rows_seen} sum={total:.0f} days={days}", flush=True)
spark.stop()
