
from functools import reduce

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel


spark = (
    SparkSession.builder
    .appName("Taxi_Missingness_Analysis")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Define the source path for the original taxi dataset.
input_path = (
    "/opt/project/data/raw/"
    "yellow_tripdata_2024-01.parquet"
)

# Select the five fields used to investigate grouped missing values.
missing_columns = [
    "passenger_count",
    "RatecodeID",
    "store_and_fwd_flag",
    "congestion_surcharge",
    "Airport_fee"
]

# Load the original dataset without modifying its contents.
df = spark.read.parquet(input_path)

# Create individual indicators for null values in the selected fields.
null_flags = [
    F.col(column).isNull().cast("int")
    for column in missing_columns
]

# Calculate the number of missing fields and identify affected records.
# Extract pickup hour to support time-based missingness analysis.
# Persist the transformed DataFrame to reduce repeated computation.
df = (
    df.withColumn(
        "missing_count",
        reduce(lambda a, b: a + b, null_flags)
    )
    .withColumn(
        "has_missing_group",
        (F.col("missing_count") > 0).cast("int")
    )
    .withColumn(
        "pickup_hour",
        F.hour("tpep_pickup_datetime")
    )
    .persist(StorageLevel.MEMORY_AND_DISK)
)

try:
    # Calculate the total number of records in the dataset.
    total_records = df.count()

    print("\n" + "=" * 65)
    print("TAXI MISSINGNESS ANALYSIS")
    print("=" * 65)
    print(f"Total records: {total_records:,}")

    # 1. Show how many records contain different numbers of missing fields.
    print("\n[1] RECORDS BY NUMBER OF MISSING FIELDS")
    df.groupBy("missing_count").count().orderBy(
        "missing_count"
    ).show(truncate=False)

    # Count records where all five selected fields are missing.
    all_missing_count = df.filter(
        F.col("missing_count") == len(missing_columns)
    ).count()

    print(
        "Records with all five fields missing: "
        f"{all_missing_count:,}"
    )

    # 2. Examine missing value patterns across different taxi vendors.
    print("\n[2] MISSINGNESS BY VENDOR")
    df.groupBy("VendorID", "missing_count").count().orderBy(
        "VendorID", "missing_count"
    ).show(truncate=False)

    # 3. Compare missing value patterns across pickup months.
    print("\n[3] MISSINGNESS BY PICKUP MONTH")
    df.groupBy(
        F.date_format(
            "tpep_pickup_datetime", "yyyy-MM"
        ).alias("pickup_month"),
        "missing_count"
    ).count().orderBy(
        "pickup_month", "missing_count"
    ).show(50, truncate=False)

    # 4. Analyze passenger count distribution by missing field group.
    print("\n[4] PASSENGER COUNT DISTRIBUTION")
    df.groupBy(
        "missing_count",
        "passenger_count"
    ).count().orderBy(
        "missing_count",
        "passenger_count"
    ).show(100, truncate=False)

    # 5. Display sample records where all five selected fields are missing.
    print("\n[5] SAMPLE OF RECORDS WITH ALL FIVE FIELDS MISSING")
    df.filter(
        F.col("missing_count") == len(missing_columns)
    ).select(
        "VendorID",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "passenger_count",
        "trip_distance",
        "RatecodeID",
        "store_and_fwd_flag",
        "PULocationID",
        "DOLocationID",
        "fare_amount",
        "congestion_surcharge",
        "Airport_fee"
    ).show(10, truncate=False)

    # Calculate missing record counts and percentages for a grouping column.
    def show_missing_rate(column, title):
        print("\n" + "=" * 65)
        print(title)
        print("=" * 65)

        result = (
            df.groupBy(column)
            .agg(
                F.count("*").alias("total_records"),
                F.sum("has_missing_group").alias(
                    "missing_records"
                )
            )
            .withColumn(
                "missing_percent",
                F.round(
                    F.col("missing_records")
                    / F.col("total_records") * 100,
                    2
                )
            )
            .orderBy(F.desc("total_records"))
        )

        result.show(20, truncate=False)

    # 6. Measure missingness rates for each taxi vendor.
    print("\n[6] MISSINGNESS RATE BY VENDOR")
    show_missing_rate("VendorID", "MISSINGNESS BY VENDOR")

    # 7. Investigate the relationship between missingness and payment type.
    print("\n[7] MISSINGNESS RATE BY PAYMENT TYPE")
    show_missing_rate(
        "payment_type",
        "MISSINGNESS BY PAYMENT TYPE"
    )

    # 8. Examine how missingness rates vary throughout the day.
    print("\n[8] MISSINGNESS RATE BY PICKUP HOUR")
    show_missing_rate(
        "pickup_hour",
        "MISSINGNESS BY PICKUP HOUR"
    )

    # 9. Identify pickup locations with higher missingness rates.
    print("\n[9] MISSINGNESS RATE BY PICKUP LOCATION")
    show_missing_rate(
        "PULocationID",
        "MISSINGNESS BY PICKUP LOCATION"
    )

    # 10. Compare trip distance and fare statistics between complete
    # records and records containing at least one missing selected field.
    print("\n[10] COMPLETE VS MISSING GROUP COMPARISON")
    df.groupBy("has_missing_group").agg(
        F.count("*").alias("records"),
        F.round(
            F.avg("trip_distance"), 2
        ).alias("avg_distance"),
        F.round(
            F.expr(
                "percentile_approx(trip_distance, 0.5)"
            ), 2
        ).alias("median_distance"),
        F.round(
            F.avg("fare_amount"), 2
        ).alias("avg_fare"),
        F.round(
            F.expr(
                "percentile_approx(fare_amount, 0.5)"
            ), 2
        ).alias("median_fare"),
        F.round(
            F.avg("total_amount"), 2
        ).alias("avg_total")
    ).orderBy("has_missing_group").show(truncate=False)

    # 11. Count records with a passenger count equal to zero.
    print("\n[11] PASSENGER COUNT ZERO CHECK")
    df.filter(
        F.col("passenger_count") == 0
    ).agg(
        F.count("*").alias("zero_passenger_records")
    ).show(truncate=False)

    # 12. Compare missing and non-missing passenger counts by payment type.
    print("\n[12] MISSINGNESS BY PAYMENT TYPE DETAIL")
    df.groupBy("payment_type").agg(
        F.count("*").alias("total_records"),
        F.sum(
            F.col("passenger_count").isNull().cast("int")
        ).alias("missing_passenger_records"),
        F.sum(
            F.col("passenger_count").isNotNull().cast("int")
        ).alias("complete_passenger_records")
    ).orderBy("payment_type").show(truncate=False)

    print("\n" + "=" * 65)
    print("MISSINGNESS ANALYSIS COMPLETED")
    print("=" * 65)

finally:
    # Release cached data and stop the Spark session.
    df.unpersist()
    spark.stop()
