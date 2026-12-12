
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Initialize a Spark session for the payment-related missingness analysis.
spark = (
    SparkSession.builder
    .appName("Payment_Missingness_Check")
    .getOrCreate()
)

# Suppress informational Spark logs to keep the analysis output readable.
spark.sparkContext.setLogLevel("ERROR")

# Load the original January 2024 taxi trip dataset.
df = spark.read.parquet(
    "/opt/project/data/raw/yellow_tripdata_2024-01.parquet"
)

# Group records by payment type and compare missing and complete passenger counts.
# The null checks are converted to integer indicators so they can be aggregated.
df.groupBy("payment_type").agg(
    F.count("*").alias("total_records"),
    F.sum(
        F.col("passenger_count").isNull().cast("int")
    ).alias("missing_records"),
    F.sum(
        F.col("passenger_count").isNotNull().cast("int")
    ).alias("complete_records")
).orderBy("payment_type").show(truncate=False)

# Confirm that the analysis has finished.
print("CHECK COMPLETED")

# Stop the Spark session and release its resources.
spark.stop()
