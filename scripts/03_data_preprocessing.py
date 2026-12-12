
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Taxi_Final_Data_Preparation")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Define input and output paths while keeping the original raw dataset unchanged.
input_path = (
    "/opt/project/data/raw/yellow_tripdata_2024-01.parquet"
)

output_path = (
    "/opt/project/data/cleaned/"
    "yellow_tripdata_2024-01_prepared.parquet"
)

# Load the original NYC Yellow Taxi dataset.
df = spark.read.parquet(input_path)

# Calculate trip duration in seconds using pickup and dropoff timestamps.
df = df.withColumn(
    "trip_duration_seconds",
    F.unix_timestamp("tpep_dropoff_datetime")
    - F.unix_timestamp("tpep_pickup_datetime")
)

# Define fields used to identify records with missing operational information.
missing_columns = [
    "passenger_count",
    "RatecodeID",
    "store_and_fwd_flag",
    "congestion_surcharge",
    "Airport_fee"
]

# Build a condition that identifies null values in any of the selected fields.
missing_condition = F.lit(False)

for col_name in missing_columns:
    missing_condition = (
        missing_condition | F.col(col_name).isNull()
    )

# Define financial fields that require negative value validation.
financial_columns = [
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee"
]

# Build a condition to identify records containing negative financial values.
negative_financial_condition = F.lit(False)

for col_name in financial_columns:
    negative_financial_condition = (
        negative_financial_condition
        | (F.col(col_name) < 0)
    )

# Assign quality flags to records with potential data quality issues.
# Multiple flags can be assigned to the same record.
df = df.withColumn(
    "quality_flags",
    F.concat_ws(
        "|",
        F.when(
            F.col("tpep_pickup_datetime").isNull()
            | F.col("tpep_dropoff_datetime").isNull(),
            "MISSING_TIMESTAMP"
        ),
        F.when(
            (F.year("tpep_pickup_datetime") != 2024)
            | (F.month("tpep_pickup_datetime") != 1),
            "PICKUP_OUTSIDE_JAN_2024"
        ),
        F.when(
            F.col("trip_duration_seconds") < 0,
            "NEGATIVE_DURATION"
        ),
        F.when(
            F.col("trip_duration_seconds") == 0,
            "ZERO_DURATION"
        ),
        F.when(
            F.col("trip_duration_seconds") > 86400,
            "EXTREME_DURATION_GT_24H"
        ),
        F.when(
            F.col("trip_distance") < 0,
            "NEGATIVE_DISTANCE"
        ),
        F.when(
            F.col("trip_distance") == 0,
            "ZERO_DISTANCE"
        ),
        F.when(
            F.col("trip_distance") > 100,
            "DISTANCE_GT_100_MILES"
        ),
        F.when(
            missing_condition,
            "MISSING_GROUP_FIELDS"
        ),
        F.when(
            negative_financial_condition,
            "FINANCIAL_NEGATIVE_REVIEW"
        ),
        F.when(
            F.col("RatecodeID") == 99,
            "UNKNOWN_RATECODE"
        )
    )
)

# Mark records without any identified quality issues as OK.
df = df.withColumn(
    "quality_flags",
    F.when(
        F.col("quality_flags") == "",
        "OK"
    ).otherwise(F.col("quality_flags"))
)

# Define conservative eligibility criteria for core trip analysis.
# Records that do not meet these criteria are retained for further review.
df = df.withColumn(
    "is_core_analysis_eligible",
    (
        F.col("tpep_pickup_datetime").isNotNull()
        & F.col("tpep_dropoff_datetime").isNotNull()
        & (F.year("tpep_pickup_datetime") == 2024)
        & (F.month("tpep_pickup_datetime") == 1)
        & (F.col("trip_duration_seconds") > 0)
        & (F.col("trip_duration_seconds") <= 86400)
        & (F.col("trip_distance") >= 0)
    )
)

# Calculate overall record counts and core analysis eligibility.
total = df.count()

eligible = df.filter(
    F.col("is_core_analysis_eligible")
).count()

# Display the data preparation summary and the number of records flagged for review.
print("\nFINAL DATA PREPARATION SUMMARY")
print("=" * 50)
print(f"Total records: {total:,}")
print(f"Eligible for core analysis: {eligible:,}")
print(f"Flagged for review: {total - df.filter(F.col('quality_flags') == 'OK').count():,}")

# Define the quality flags included in the validation summary.
flags = [
    "MISSING_TIMESTAMP",
    "PICKUP_OUTSIDE_JAN_2024",
    "NEGATIVE_DURATION",
    "ZERO_DURATION",
    "EXTREME_DURATION_GT_24H",
    "NEGATIVE_DISTANCE",
    "ZERO_DISTANCE",
    "DISTANCE_GT_100_MILES",
    "MISSING_GROUP_FIELDS",
    "FINANCIAL_NEGATIVE_REVIEW",
    "UNKNOWN_RATECODE"
]

# Count and display records associated with each quality flag.
print("\nQUALITY FLAG COUNTS")
print("=" * 50)

for flag in flags:
    count = df.filter(
        F.col("quality_flags").contains(flag)
    ).count()

    print(f"{flag:35}: {count:,}")

# Save the prepared dataset in Parquet format without modifying the raw input.
df.write.mode("overwrite").parquet(output_path)

print("\nPREPARED DATA SAVED SUCCESSFULLY")
print(output_path)

spark.stop()
