
from pyspark.sql import SparkSession

# Initialize Spark and configure HDFS as the default filesystem.
# This allows Spark to access Hadoop data through the NameNode.
spark = (
    SparkSession.builder
    .appName("Taxi-HDFS-Integration-Test")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
    .getOrCreate()
)

# Define the HDFS path containing the prepared January 2024 taxi dataset.
path = "hdfs://namenode:9000/taxi/data/cleaned/yellow_tripdata_2024-01_prepared.parquet"

# Read the prepared Parquet dataset directly from HDFS.
df = spark.read.parquet(path)

# Display basic information to verify successful data access.
print("HDFS + SPARK INTEGRATION TEST")
print("Total rows:", df.count())
print("Total columns:", len(df.columns))

# Display selected trip fields to verify that the dataset was read correctly.
df.select(
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "total_amount"
).show(5, truncate=False)

# Stop the Spark session and release its resources.
spark.stop()
