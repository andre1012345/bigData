from pyspark.sql import SparkSession, functions as F

# Initialize Spark session
spark = SparkSession.builder.appName("CustomerTransactionsAnalysis").getOrCreate()

transactions_path = "/data/my_exercise_spark/ex01_purchases/data/transactions_big/*.csv"
output_path = "/data/my_exercise_spark/ex01_purchases/data/output/customer_totals"

# Step 1: Load the dataset
df = (
    spark.read.csv(transactions_path, header=True, inferSchema=True)
    .select("customer_id", "amount")
    .dropna(subset=["customer_id", "amount"])
)

# Step 2: Filter transactions where the amount is greater than 100
filtered_df = df.filter(df["amount"] > 100)

# Step 3: Group by customer ID and sum the total amount spent
grouped_df = filtered_df.groupBy("customer_id").agg(
    F.sum("amount").alias("total_spent")
)

# Step 4: Show the final result
grouped_df.show(truncate=False)

#  Save the result to a CSV file
(
    grouped_df.orderBy(F.desc("total_spent"))
    .coalesce(1)
    .write.mode("overwrite")
    .option("header", True)
    .csv(output_path)
)

print(f"\nAggregated results written to: {output_path}")
# Stop the Spark session
spark.stop()
