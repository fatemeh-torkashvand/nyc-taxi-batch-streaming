
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Initialize a Spark session for analyzing taxi trip distances.
spark = (
    SparkSession.builder
    .appName("Taxi_Trip_Distance_Analysis")
    .getOrCreate()
)

# Suppress informational Spark logs to keep the analysis output readable.
spark.sparkContext.setLogLevel("ERROR")

# Load the original January 2024 taxi trip dataset.
df = spark.read.parquet(
    "/opt/project/data/raw/yellow_tripdata_2024-01.parquet"
)

# Count all records to calculate validation percentages.
total = df.count()

# 3. Calculate basic descriptive statistics for trip distances.
# The median is estimated using Spark's approximate percentile function.
print("\nTRIP DISTANCE STATISTICS")
print("=" * 55)

df.select(
    F.min("trip_distance").alias("minimum"),
    F.max("trip_distance").alias("maximum"),
    F.round(F.avg("trip_distance"), 2).alias("average"),
    F.round(
        F.expr("percentile_approx(trip_distance, 0.5)"), 2
    ).alias("median")
).show(truncate=False)

# 4. Calculate approximate percentiles to examine the distance distribution.
# Higher percentiles help identify unusually long trips and extreme values.
print("\nTRIP DISTANCE PERCENTILES")
print("=" * 55)

percentiles = df.approxQuantile(
    "trip_distance",
    [0.01, 0.05, 0.25, 0.50, 0.75,
     0.95, 0.99, 0.995, 0.999],
    0.0001
)

# Define labels corresponding to the requested percentile values.
labels = [
    "1%", "5%", "25%", "50%", "75%",
    "95%", "99%", "99.5%", "99.9%"
]

# Display each percentile with its corresponding distance value.
for label, value in zip(labels, percentiles):
    print(f"{label:>7}: {value:,.2f}")

# 5. Define distance validation conditions for identifying unusual records.
# Each condition is evaluated independently against the full dataset.
print("\nDISTANCE VALIDATION SUMMARY")
print("=" * 55)

conditions = [
    ("Negative distance", F.col("trip_distance") < 0),
    ("Zero distance", F.col("trip_distance") == 0),
    ("Distance over 50 miles", F.col("trip_distance") > 50),
    ("Distance over 100 miles", F.col("trip_distance") > 100),
    ("Distance over 500 miles", F.col("trip_distance") > 500)
]

# Calculate the record count and percentage for each distance condition.
for name, condition in conditions:
    count = df.filter(condition).count()
    percentage = count / total * 100

    print(
        f"{name}: {count:,} "
        f"({percentage:.4f}%)"
    )

# 6. Display sample trips with zero recorded distance.
# These records may require review alongside their timestamps and fare values.
print("\nZERO DISTANCE EXAMPLES")
print("=" * 55)

df.filter(
    F.col("trip_distance") == 0
).select(
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "fare_amount",
    "total_amount",
    "payment_type"
).show(10, truncate=False)

# 7. Inspect trips with distances exceeding 100 miles.
# Sort by distance in descending order to display the most extreme records first.
print("\nEXTREME DISTANCE EXAMPLES")
print("=" * 55)

df.filter(
    F.col("trip_distance") > 100
).select(
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "fare_amount",
    "total_amount",
    "payment_type"
).orderBy(
    F.desc("trip_distance")
).show(20, truncate=False)

# 8. Display records with negative trip distances for data quality inspection.
print("\nNEGATIVE DISTANCE EXAMPLES")
print("=" * 55)

df.filter(
    F.col("trip_distance") < 0
).select(
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "fare_amount",
    "total_amount"
).show(20, truncate=False)

# Indicate that the trip distance analysis has finished.
print("\nTRIP DISTANCE ANALYSIS COMPLETED")

# Stop the Spark session and release its resources.
spark.stop()
