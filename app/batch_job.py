"""Spark batch job: reads the purchases archived in HDFS, computes statistics
per store and per category, and writes them as TSV for the HBase import.

    spark-submit --master yarn /root/projet/batch_job.py
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, concat, count, lit, round as _round, sum as _sum
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

HDFS = "hdfs://hadoop-master:9000/projet"

spark = SparkSession.builder.appName("PurchasesBatchStats").getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions", "4")  # small data: 4 partitions instead of 200
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("ts", StringType()),
    StructField("store", StringType()),
    StructField("category", StringType()),
    StructField("amount", DoubleType()),
    StructField("payment", StringType()),
])

df = spark.read.csv(f"{HDFS}/raw", schema=schema)
print(f"Purchases in HDFS: {df.count()}")


def stats(group_col, prefix):
    """One row per group. Row key = '<prefix>:<value>', e.g. 'store:Tunis'."""
    return (df.groupBy(group_col)
            .agg(count("*").alias("nb_sales"),
                 _round(_sum("amount"), 2).alias("revenue"),
                 _round(avg("amount"), 2).alias("avg_basket"))
            .select(concat(lit(prefix + ":"), col(group_col)).alias("rowkey"),
                    "nb_sales", "revenue", "avg_basket"))


result = (stats("store", "store")
          .union(stats("category", "category"))
          .union(stats("payment", "payment"))
          .orderBy("rowkey"))
result.show(truncate=False)

# TSV without header: rowkey \t nb_sales \t revenue \t avg_basket  (format expected by ImportTsv)
(result.coalesce(1).write.mode("overwrite")
 .option("sep", "\t")
 .csv(f"{HDFS}/stats"))
print(f"Statistics written to {HDFS}/stats")

spark.stop()
