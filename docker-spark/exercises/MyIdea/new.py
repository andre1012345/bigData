from pyspark.sql import SparkSession, functions as F

INPUT_GLOB = "data/daily/*.csv"
VIP_SHARE = 0.10   # Top 10% customers = VIP

# 1) Start Spark
spark = (
    SparkSession.builder
        .appName("CustomerSegmentation")
        .getOrCreate()
)

# 2) Load CSVs
transactions = (
    spark.read
         .option("header", True)
         .option("inferSchema", True)
         .csv(INPUT_GLOB)
)

# 3) Select & clean columns
transactions = (
    transactions
        .select("customer_id", "amount")
        .dropna(subset=["customer_id", "amount"])
        .withColumn("amount", F.col("amount").cast("double"))
)

# 4) Spending per customer
by_customer = (
    transactions
        .groupBy("customer_id")
        .agg(F.sum("amount").alias("total_spent"))
        .cache()
)

# 5) Total revenue (needed only to compute % of total)
total_revenue = (
    by_customer
        .agg(F.sum("total_spent").alias("revenue"))
        .first()["revenue"]
)

# 6) Percentile threshold for VIPs (top 10%)
threshold = by_customer.approxQuantile(
    "total_spent",
    [1 - VIP_SHARE],   # 90th percentile
    0.0
)[0]

# 7) Assign segment: VIP vs Regular
segmented = (
    by_customer
        .withColumn(
            "segment",
            F.when(F.col("total_spent") >= threshold, "VIP")
             .otherwise("Regular")
        )
)

# 8) KPIs per segment
seg_stats = (
    segmented
        .groupBy("segment")
        .agg(
            F.count("*").alias("n_customers"),
            F.round(F.sum("total_spent"), 2).alias("segment_total_spent"),
            F.round(F.avg("total_spent"), 2).alias("avg_spent_per_customer")
        )
        .withColumn(
            "pct_of_total_spent",
            F.round(F.col("segment_total_spent") / F.lit(total_revenue) * 100, 2)
        )
        .orderBy(F.desc("segment_total_spent"))
)

seg_stats.show(truncate=False)

spark.stop()