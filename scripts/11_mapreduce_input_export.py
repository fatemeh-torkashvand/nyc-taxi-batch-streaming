
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Initialize a Spark session for preparing MapReduce input data.
spark = (
    SparkSession.builder
    .appName("Taxi_MapReduce_Input_Export")
    .getOrCreate()
)

# Define the HDFS location of the preprocessed taxi trip dataset.
input_path = (
    "hdfs://namenode:9000/taxi/data/cleaned/"
    "yellow_tripdata_2024-01_prepared.parquet"
)

# Define the HDFS destination for the exported pickup location identifiers.
output_path = (
    "hdfs://namenode:9000/taxi/mapreduce/input/pickup_locations"
)

# Read the prepared Parquet dataset from HDFS.
df = spark.read.parquet(input_path)

# Retain records that meet the core analysis eligibility criteria
# and contain a valid pickup location identifier.
eligible = df.filter(
    (col("is_core_analysis_eligible") == True) &
    col("PULocationID").isNotNull()
)

# Select the pickup location identifier and convert it to a string.
# The output column is named "value" for compatibility with text-based processing.
result = eligible.select(
    col("PULocationID").cast("string").alias("value")
)

# Report the number of eligible records prepared for the MapReduce job.
print("Eligible records for MapReduce:", result.count())

# Export the selected identifiers as text files in HDFS.
# Overwrite mode replaces any existing output at the destination path.
result.write.mode("overwrite").text(output_path)

# Confirm the HDFS destination after the export operation completes.
print("MapReduce input successfully saved to:", output_path)

# Stop the Spark session and release its resources.
spark.stop()
