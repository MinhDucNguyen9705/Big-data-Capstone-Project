from pyspark.sql import SparkSession, functions as F
import datetime as t
s=SparkSession.builder.master("local[1]").config("spark.ui.enabled","false").getOrCreate()
s.sparkContext.setLogLevel("ERROR")
for days in (30,):
  dates=[str(t.date(2025,9,1)+t.timedelta(i)) for i in range(days)]
  df=s.createDataFrame([(d,) for d in dates],"date string")
  for n in (64,128,256):
    r=df.select(F.expr(f"pmod(hash(date),{n})").alias("p")).groupBy("p").count().collect()
    print(days,"days n=",n,"dates per partition:",sorted([x["count"] for x in r],reverse=True), flush=True)
