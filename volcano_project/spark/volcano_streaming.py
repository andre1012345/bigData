import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    coalesce,
    col,
    from_json,
    greatest,
    least,
    lit,
    max as smax,
    min as smin,
    struct,
    to_timestamp,
)
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# -----------------------------
# CONFIG
# -----------------------------
SPARK_MASTER = os.getenv("SPARK_MASTER")
SPARK_JARS_PACKAGES = os.getenv("SPARK_JARS_PACKAGES")
SHUFFLE_PARTITIONS = int(os.getenv("SHUFFLE_PARTITIONS", "10"))

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "broker-1:9092,broker-2:9092",
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "volcano_observations")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")

HDFS_RISK = os.getenv("HDFS_RISK", "hdfs://namenode:8020/volcano/risk")
CHECKPOINT_DIR = os.getenv(
    "CHECKPOINT_DIR",
    "hdfs://namenode:8020/volcano/checkpoints/risk_simple",
)

ALERT_THRESHOLD = float(os.getenv("ALERT_THRESHOLD", "0.70"))
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "60 seconds")

builder = SparkSession.builder.appName("VolcanoRiskStreaming")
if SPARK_MASTER:
    builder = builder.master(SPARK_MASTER)
if SPARK_JARS_PACKAGES:
    builder = builder.config("spark.jars.packages", SPARK_JARS_PACKAGES)
builder = builder.config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))

spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType(
    [
        StructField("event_time", StringType(), True),
        StructField("volcano_id", StringType(), True),
        StructField("tremor", DoubleType(), True),
        StructField("so2", DoubleType(), True),
        StructField("temp", DoubleType(), True),
    ]
)

raw_events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", STARTING_OFFSETS)
    .option("failOnDataLoss", "false")
    .load()
)

events = (
    raw_events.select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn(
        "event_time",
        coalesce(
            to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"),
            to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ssXXX"),
        ),
    )
    .filter(col("event_time").isNotNull() & col("volcano_id").isNotNull())
)

def write_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return

    bounds = batch_df.agg(
        smin("event_time").alias("start"),
        smax("event_time").alias("end"),
    )
    aggregated = batch_df.groupBy("volcano_id").agg(
        avg("tremor").alias("avg_tremor"),
        avg("so2").alias("avg_so2"),
        avg("temp").alias("avg_temp"),
    )

    scored = (
        aggregated.withColumn(
            "risk_score_raw",
            lit(0.40) * (col("avg_tremor") / lit(5.0))
            + lit(0.35) * (col("avg_so2") / lit(20.0))
            + lit(0.25) * (col("avg_temp") / lit(120.0)),
        )
        .withColumn("risk_score", least(greatest(col("risk_score_raw"), lit(0.0)), lit(1.0)))
        .drop("risk_score_raw")
        .withColumn("is_alert", col("risk_score") >= lit(ALERT_THRESHOLD))
    )

    out = (
        scored.crossJoin(bounds)
        .withColumn("window", struct(col("start").alias("start"), col("end").alias("end")))
        .drop("start", "end")
    )
    out.write.mode("append").parquet(HDFS_RISK)


query = (
    events.writeStream.foreachBatch(write_batch)
    .option("checkpointLocation", CHECKPOINT_DIR)
    .trigger(processingTime=TRIGGER_INTERVAL)
    .start()
)

query.awaitTermination()
