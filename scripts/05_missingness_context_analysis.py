
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Taxi_Missingness_Context")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Define the source path and load the original taxi dataset.
path = "/opt/project/data/raw/yellow_tripdata_2024-01.parquet"
df = spark.read.parquet(path)

# List the fields associated with the grouped missing value pattern.
missing_columns = [
    "passenger_count",
    "RatecodeID",
    "store_and_fwd_flag",
    "congestion_surcharge",
    "Airport_fee"
]

# Identify records with a missing passenger count.
# This field represents the previously observed grouped missingness pattern.
missing_condition = F.col("passenger_count").isNull()

# Create an indicator to distinguish records with missing information.
df = df.withColumn(
    "has_missing_group",
    missing_condition.cast("int")
)

# Calculate missing record counts and percentages for a selected grouping column.
def show_missing_rate(column, title):
    print("\n" + "=" * 65)
    print(title)
    print("=" * 65)

    result = (
        df.groupBy(column)
        .agg(
            F.count("*").alias("total_records"),
            F.sum("has_missing_group").alias("missing_records")
        )
        .withColumn(
            "missing_percent",
            F.round(
                F.col("missing_records") /
                F.col("total_records") * 100, 2
            )
        )
        .orderBy(F.desc("total_records"))
    )

    result.show(20, truncate=False)


# 1. Examine missingness patterns across taxi vendors.
show_missing_rate("VendorID", "MISSINGNESS BY VENDOR")

# 2. Investigate missingness rates across payment types.
show_missing_rate("payment_type", "MISSINGNESS BY PAYMENT TYPE")

# 3. Extract pickup hour to examine time-based missingness patterns.
df = df.withColumn(
    "pickup_hour",
    F.hour("tpep_pickup_datetime")
)

show_missing_rate("pickup_hour", "MISSINGNESS BY PICKUP HOUR")

# 4. Examine missingness rates across pickup locations.
show_missing_rate("PULocationID", "MISSINGNESS BY PICKUP LOCATION")

# 5. Compare numerical trip characteristics between complete and missing groups.
print("\n" + "=" * 65)
print("COMPLETE VS MISSING GROUP COMPARISON")
print("=" * 65)

df.groupBy("has_missing_group").agg(
    F.count("*").alias("records"),
    F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
    F.round(F.expr("percentile_approx(trip_distance, 0.5)"), 2).alias("median_distance"),
    F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
    F.round(F.expr("percentile_approx(fare_amount, 0.5)"), 2).alias("median_fare"),
    F.round(F.avg("total_amount"), 2).alias("avg_total")
).orderBy("has_missing_group").show(truncate=False)

# 6. Count records with zero passengers as an additional data quality check.
print("\n" + "=" * 65)
print("PASSENGER COUNT ZERO CHECK")
print("=" * 65)

df.filter(
    F.col("passenger_count") == 0
).agg(
    F.count("*").alias("zero_passenger_records")
).show(truncate=False)

print("\nMISSINGNESS CONTEXT ANALYSIS COMPLETED")

# Stop the Spark session and release its resources.
spark.stop()
