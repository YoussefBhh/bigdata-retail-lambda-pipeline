"""Spark Structured Streaming: Kafka topic `purchases` -> HDFS + live console + dashboard snapshot.

    spark-submit --master local[2] \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
        /root/projet/streaming_job.py
"""
import json
import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, from_json, round as _round, sum as _sum
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

HDFS = "hdfs://hadoop-master:9000/projet"
SNAPSHOT_PATH = "/root/projet/live_snapshot.json"
ALERT_THRESHOLD = 500.0

spark = SparkSession.builder.appName("PurchasesStreaming").getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions", "4")  # small data: 4 partitions instead of 200
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("ts", StringType()),
    StructField("store", StringType()),
    StructField("category", StringType()),
    StructField("amount", DoubleType()),
    StructField("payment", StringType()),
])

# 1. Read the Kafka topic as an unbounded table
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "localhost:9092")
       .option("subscribe", "purchases")
       .option("startingOffsets", "earliest")
       .load())

# 2. Kafka value (bytes) -> JSON -> columns
purchases = (raw.select(from_json(col("value").cast("string"), schema).alias("p"))
             .select("p.*")
             .where(col("store").isNotNull()))

# 3a. Sink 1: archive every purchase in HDFS (CSV files, one batch every 10 s)
archive = (purchases.writeStream
           .format("csv")
           .option("path", f"{HDFS}/raw")
           .option("checkpointLocation", f"{HDFS}/checkpoints/raw")
           .trigger(processingTime="10 seconds")
           .start())

# 3b. Sink 2: live revenue per store, printed in the console
live = (purchases.groupBy("store")
        .agg(count("*").alias("nb_sales"), _round(_sum("amount"), 2).alias("revenue"))
        .orderBy(col("revenue").desc()))

dashboard = (live.writeStream
             .outputMode("complete")
             .format("console")
             .option("truncate", False)
             .trigger(processingTime="10 seconds")
             .start())

# 3c. Sink 3: save lightweight live metrics & high-value alerts for the web dashboard
live_state = {
    "total_sales": 0,
    "total_revenue": 0.0,
    "stores": {},
    "history": [],
    "alerts": [],
}


def save_snapshot(batch_df, batch_id):
    rows = batch_df.collect()
    batch_sales = len(rows)
    batch_revenue = 0.0

    for r in rows:
        amt = float(r["amount"] or 0.0)
        store = r["store"]
        batch_revenue += amt
        live_state["total_sales"] += 1
        live_state["total_revenue"] = round(live_state["total_revenue"] + amt, 2)

        s_entry = live_state["stores"].setdefault(store, {"nb_sales": 0, "revenue": 0.0})
        s_entry["nb_sales"] += 1
        s_entry["revenue"] = round(s_entry["revenue"] + amt, 2)

        if amt >= ALERT_THRESHOLD:
            live_state["alerts"].insert(0, {
                "ts": r["ts"],
                "store": store,
                "category": r["category"],
                "amount": round(amt, 2),
                "payment": r["payment"],
            })

    live_state["alerts"] = live_state["alerts"][:10]
    live_state["history"].append({
        "batch": batch_id,
        "time": datetime.now().strftime("%H:%M:%S"),
        "sales": batch_sales,
        "revenue": round(batch_revenue, 2),
    })
    live_state["history"] = live_state["history"][-20:]

    payload = {
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "alert_threshold": ALERT_THRESHOLD,
        **live_state,
    }
    tmp = SNAPSHOT_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f)
    os.replace(tmp, SNAPSHOT_PATH)


json_sink = (purchases.writeStream
             .foreachBatch(save_snapshot)
             .trigger(processingTime="10 seconds")
             .start())

spark.streams.awaitAnyTermination()
