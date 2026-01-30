from pyspark.sql import SparkSession
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator

# 1) Session
spark = SparkSession.builder.appName("Scenario2-Reasoning").getOrCreate()

# 2) Read CSV → DataFrame
DATA_PATH = r"/data/customer_data_folder/*.csv" 
df = spark.read.csv(DATA_PATH, header=True, inferSchema=True)

# 3) (Optional) scaling for linear models
assembler = VectorAssembler(inputCols=["age", "income", "gender"], outputCol="features_raw")
scaler = StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True)

# 4) Model
lr = LogisticRegression(featuresCol="features", labelCol="label")  # consider weightCol if imbalance

# 5) Pipeline (preprocessing → model)
pipe = Pipeline(stages=[assembler, scaler, lr])

# 6) Split
train, test = df.randomSplit([0.8, 0.2], seed=42)

# 7) Fit + predict
model = pipe.fit(train)          # <-- triggers computation
pred = model.transform(test)     # adds prediction, probability, rawPrediction

# 8) Evaluate
evaluator = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction")  # AUC
auc = evaluator.evaluate(pred)

# Also useful:
# from pyspark.ml.evaluation import MulticlassClassificationEvaluator
# acc = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="accuracy").evaluate(pred)

print("Test AUC:", auc)

spark.stop()
