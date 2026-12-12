
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Initialize a Spark session for analyzing taxi trip durations.
spark = (
    SparkSession.builder
    .appName("Taxi_Duration_Analysis")
    .getOrCreate()
)

# Suppress informational logs to make analysis results easier to read.
spark.sparkContext.setLogLevel("ERROR")

# Load the original January 2024 taxi trip dataset.
df = spark.read.parquet(
    "/opt/project/data/raw/yellow_tripdata_2024-01.parquet"
)

# Calculate the elapsed time between pickup and dropoff in seconds.
# Unix timestamps provide a numeric representation of the trip duration.
df = df.withColumn(
    "duration_seconds",
    F.unix_timestamp("tpep_dropoff_datetime")
    - F.unix_timestamp("tpep_pickup_datetime")
)

# Count all records to provide context for the duration analysis.
total_records = df.count()

# Display the analysis title and total number of records.
print("\n" + "=" * 60)
print("TAXI TRIP DURATION ANALYSIS")
print("=" * 60)

print(f"Total records: {total_records:,}")

# 4. Calculate approximate duration percentiles.
# These percentiles help describe the distribution and identify unusually long trips.
print("\nDURATION PERCENTILES")
print("=" * 60)

percentiles = df.approxQuantile(
    "duration_seconds",
    [0.01, 0.05, 0.25, 0.50, 0.75,
     0.95, 0.99, 0.995, 0.999, 0.9995, 0.9999],
    0.0001
)

# Define labels corresponding to the requested percentile values.
labels = [
    "1%", "5%", "25%", "50%", "75%",
    "95%", "99%", "99.5%", "99.9%",
    "99.95%", "99.99%"
]

# Print each percentile in seconds and its equivalent in minutes.
for label, value in zip(labels, percentiles):
    print(
        f"{label:>7}: {value:>10,.0f} seconds "
        f"({value / 60:,.1f} minutes)"
    )

# 5. Calculate basic descriptive statistics for trip durations.
print("\nDURATION STATISTICS")
print("=" * 60)

df.select(
    F.round(F.min("duration_seconds"), 2).alias("min_seconds"),
    F.round(F.max("duration_seconds"), 2).alias("max_seconds"),
    F.round(F.avg("duration_seconds"), 2).alias("avg_seconds")
).show(truncate=False)

# 6. Identify trips with negative durations.
# A negative duration indicates that the dropoff timestamp precedes pickup.
print("\nNEGATIVE DURATION RECORDS")
print("=" * 60)

negative_df = df.filter(
    F.col("duration_seconds") < 0
)

print(f"Count: {negative_df.count():,}")

# Display sample details to help investigate records with negative durations.
negative_df.select(
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "duration_seconds",
    "trip_distance",
    "fare_amount",
    "total_amount"
).orderBy(
    "duration_seconds"
).show(60, truncate=False)

# 7. Count trips whose pickup and dropoff timestamps are identical.
print("\nZERO DURATION RECORDS")
print("=" * 60)

zero_count = df.filter(
    F.col("duration_seconds") == 0
).count()

print(f"Count: {zero_count:,}")

# 8. Identify trips with durations exceeding 24 hours.
# These records may require additional review because of their unusually long duration.
print("\nDURATION OVER 24 HOURS")
print("=" * 60)

long_df = df.filter(
    F.col("duration_seconds") > 86400
)

print(f"Count: {long_df.count():,}")

# Display the longest trips first to support inspection of extreme duration values.
long_df.select(
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "duration_seconds",
    "trip_distance",
    "fare_amount",
    "total_amount"
).orderBy(
    F.desc("duration_seconds")
).show(20, truncate=False)

# 9. Summarize the frequency of records exceeding selected duration thresholds.
# Each condition is evaluated independently against the complete dataset.
print("\nDURATION VALIDATION SUMMARY")
print("=" * 60)

conditions = [
    ("Negative duration", F.col("duration_seconds") < 0),
    ("Zero duration", F.col("duration_seconds") == 0),
    ("Duration over 1 hour", F.col("duration_seconds") > 3600),
    ("Duration over 2 hours", F.col("duration_seconds") > 7200),
    ("Duration over 24 hours", F.col("duration_seconds") > 86400)
]

# Calculate the record count and percentage for each validation condition.
for name, condition in conditions:
    count = df.filter(condition).count()
    percentage = count / total_records * 100

    print(
        f"{name}: {count:,} "
        f"({percentage:.4f}%)"
    )

# Indicate that all duration analysis sections have finished.
print("\nDURATION ANALYSIS COMPLETED")


# 10. Stop the Spark session and release its resources.
spark.stop()
