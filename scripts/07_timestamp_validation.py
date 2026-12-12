
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Initialize Spark for validating pickup and dropoff timestamps.
spark = (
    SparkSession.builder
    .appName("Taxi_Timestamp_Validation")
    .getOrCreate()
)

# Reduce Spark log verbosity to keep validation results readable.
spark.sparkContext.setLogLevel("ERROR")

# Load the original January 2024 taxi trip dataset.
df = spark.read.parquet(
    "/opt/project/data/raw/yellow_tripdata_2024-01.parquet"
)

# Calculate trip duration in seconds using the pickup and dropoff timestamps.
# Unix timestamps allow the elapsed time to be measured numerically.
df = df.withColumn(
    "duration_seconds",
    F.unix_timestamp("tpep_dropoff_datetime")
    - F.unix_timestamp("tpep_pickup_datetime")
)

# Count all records to use as the denominator for validation percentages.
total = df.count()

# Define timestamp validation rules and their corresponding failure conditions.
checks = [
    ("Negative duration",
     F.col("duration_seconds") < 0),

    ("Zero duration",
     F.col("duration_seconds") == 0),

    ("Duration over 24 hours",
     F.col("duration_seconds") > 86400),

    ("Pickup before Jan 2024",
     F.col("tpep_pickup_datetime") <
     F.lit("2024-01-01").cast("timestamp")),

    ("Pickup after Jan 2024",
     F.col("tpep_pickup_datetime") >=
     F.lit("2024-02-01").cast("timestamp")),

    ("Dropoff before pickup",
     F.col("tpep_dropoff_datetime") <
     F.col("tpep_pickup_datetime"))
]

# Print the total dataset size before reporting individual validation results.
print("\nTIMESTAMP VALIDATION SUMMARY")
print("=" * 55)
print(f"Total records: {total:,}")

# Evaluate each validation condition and calculate its share of all records.
for name, condition in checks:
    count = df.filter(condition).count()
    percentage = round(count / total * 100, 3)

    print(
        f"{name}: {count:,} "
        f"({percentage}%)"
    )

# Display sample records with negative or unusually long trip durations.
# These examples help inspect the underlying timestamp values.
print("\nINVALID TIMESTAMP EXAMPLES")
df.filter(
    (F.col("duration_seconds") < 0) |
    (F.col("duration_seconds") > 86400)
).select(
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "duration_seconds",
    "VendorID",
    "payment_type"
).show(10, truncate=False)

# Stop the Spark session and release its resources.
spark.stop()
