
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType
import os


# Define HDFS input, local lookup, and analytics output paths.
INPUT_PATH = (
    "hdfs://namenode:9000/taxi/data/cleaned/"
    "yellow_tripdata_2024-01_prepared.parquet"
)

ZONE_LOOKUP_PATH = (
    "/opt/project/data/raw/taxi_zone_lookup.csv"
)

OUTPUT_PATH = "/opt/project/data/analytics"

# Set conservative plausibility limits for regular trip and financial analysis.
# These thresholds help exclude extreme values from selected analytical metrics.
MAX_DISTANCE_MILES = 100
MAX_DURATION_SECONDS = 6 * 60 * 60
MAX_FARE_AMOUNT = 500
MAX_TOTAL_AMOUNT = 600


# Initialize the Spark session used for the analytics pipeline.
spark = (
    SparkSession.builder
    .appName("NYCTaxiSparkAnalytics")
    .getOrCreate()
)

# Set the Spark logging level to reduce unnecessary console output.
spark.sparkContext.setLogLevel("WARN")

# Create the output directory if it does not already exist.
os.makedirs(OUTPUT_PATH, exist_ok=True)


# Define a reusable function for exporting Spark DataFrames as CSV files.
def save_csv(dataframe, name):
    output = os.path.join(OUTPUT_PATH, name)

    # Combine the output into one partition and save it with a header row.
    # Overwrite mode replaces any previous results for the same output name.
    (
        dataframe.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(output)
    )

    # Report the destination of the saved analytics result.
    print("Saved:", output)


# 1. Read the prepared taxi dataset from HDFS.

print("Reading prepared taxi data...")

df = spark.read.parquet(INPUT_PATH)

# Select records that passed the core analysis eligibility criteria.
eligible = df.filter(
    F.col("is_core_analysis_eligible") == True
)

# Report the original dataset size and the number of eligible records.
print("Total records:", df.count())
print("Eligible records:", eligible.count())


# 2. Load the taxi zone lookup table for location descriptions.

print("Loading taxi zone lookup...")

# Read the CSV lookup, infer column types, and retain the location attributes
# required to associate location identifiers with boroughs and zone names.
zones = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(ZONE_LOOKUP_PATH)
    .select(
        F.col("LocationID").cast("int").alias("LocationID"),
        F.col("Borough"),
        F.col("Zone")
    )
    .dropDuplicates(["LocationID"])
)


# 3. Add date and hour dimensions derived from pickup timestamps.
# These columns support daily and hourly trip volume aggregations.

trips = (
    eligible
    .withColumn(
        "pickup_date",
        F.to_date("tpep_pickup_datetime")
    )
    .withColumn(
        "pickup_hour",
        F.hour("tpep_pickup_datetime")
    )
)


# 4. Aggregate eligible trip counts by pickup date.
# Records without a valid derived pickup date are excluded from this summary.

daily = (
    trips
    .filter(F.col("pickup_date").isNotNull())
    .groupBy("pickup_date")
    .agg(F.count("*").alias("trip_count"))
    .orderBy("pickup_date")
)

save_csv(daily, "daily_trips")


# 5. Aggregate eligible trip counts by hour of the day.
# Grouping by pickup hour helps reveal daily demand patterns.

hourly = (
    trips
    .filter(F.col("pickup_hour").isNotNull())
    .groupBy("pickup_hour")
    .agg(F.count("*").alias("trip_count"))
    .orderBy("pickup_hour")
)

save_csv(hourly, "hourly_trips")


# 6. Define financial and trip plausibility conditions.
# A record must contain all required values and satisfy every configured limit.

print("Validating financial and trip records...")

financial_valid_condition = (
    F.col("fare_amount").isNotNull()
    & F.col("total_amount").isNotNull()
    & F.col("trip_distance").isNotNull()
    & F.col("trip_duration_seconds").isNotNull()

    & (F.col("fare_amount") >= 0)
    & (F.col("fare_amount") <= MAX_FARE_AMOUNT)

    & (F.col("total_amount") >= 0)
    & (F.col("total_amount") <= MAX_TOTAL_AMOUNT)

    & (F.col("trip_distance") > 0)
    & (F.col("trip_distance") <= MAX_DISTANCE_MILES)

    & (F.col("trip_duration_seconds") > 0)
    & (F.col("trip_duration_seconds") <= MAX_DURATION_SECONDS)
)

# Create a separate DataFrame containing records that satisfy all conditions.
financial_trips = trips.filter(financial_valid_condition)

# Calculate the eligible and financially valid record counts.
eligible_count = eligible.count()
financial_count = financial_trips.count()

# Report the number of records excluded by the financial validation rules.
print("Eligible records:", eligible_count)
print("Financially valid records:", financial_count)
print("Excluded financial records:", eligible_count - financial_count)


# 7. Generate a summary of financial data quality across eligible records.
# The metrics identify excluded records and selected categories of unusual values.

financial_quality = eligible.agg(
    F.count("*").alias("eligible_trip_records"),

    F.sum(
        F.when(financial_valid_condition, 1).otherwise(0)
    ).alias("financial_valid_records"),

    F.sum(
        F.when(~financial_valid_condition, 1).otherwise(0)
    ).alias("excluded_financial_records"),

    F.sum(
        F.when(F.col("fare_amount") < 0, 1).otherwise(0)
    ).alias("negative_fare_records"),

    F.sum(
        F.when(F.col("total_amount") < 0, 1).otherwise(0)
    ).alias("negative_total_records"),

    F.sum(
        F.when(F.col("trip_distance") <= 0, 1).otherwise(0)
    ).alias("nonpositive_distance_records"),

    F.sum(
        F.when(
            F.col("trip_distance") > MAX_DISTANCE_MILES,
            1
        ).otherwise(0)
    ).alias("extreme_distance_records"),

    F.sum(
        F.when(
            F.col("trip_duration_seconds") > MAX_DURATION_SECONDS,
            1
        ).otherwise(0)
    ).alias("extreme_duration_records"),

    F.sum(
        F.when(
            F.col("fare_amount") > MAX_FARE_AMOUNT,
            1
        ).otherwise(0)
    ).alias("extreme_fare_records"),

    F.sum(
        F.when(
            F.col("total_amount") > MAX_TOTAL_AMOUNT,
            1
        ).otherwise(0)
    ).alias("extreme_total_records")
)

# Export the financial quality metrics for dashboard reporting.
save_csv(financial_quality, "financial_quality_summary")


# 8. Calculate revenue-related and average trip metrics.
# These calculations use only records that passed the financial validation rules.

revenue = financial_trips.agg(
    F.count("*").alias("trip_count"),

    F.sum("total_amount").alias("total_revenue"),

    F.avg("total_amount").alias("average_total_amount"),

    F.avg("fare_amount").alias("average_fare_amount"),

    F.sum("tip_amount").alias("total_tips"),

    F.avg("trip_distance").alias("average_trip_distance")
)

# Save the aggregated financial metrics for downstream dashboard use.
save_csv(revenue, "revenue_summary")


# 9. Identify the most frequently used pickup zones.
# Join location identifiers with the lookup table to include readable area names.

pickup_counts = (
    trips
    .filter(F.col("PULocationID").isNotNull())
    .groupBy("PULocationID")
    .agg(F.count("*").alias("trip_count"))
)

# Enrich pickup counts with borough and zone information.
# Missing lookup values are replaced with descriptive fallback labels.
pickup_zones = (
    pickup_counts
    .join(
        zones,
        pickup_counts.PULocationID == zones.LocationID,
        "left"
    )
    .withColumn(
        "pickup_area",
        F.concat_ws(
            " - ",
            F.coalesce(F.col("Borough"), F.lit("Unknown")),
            F.coalesce(F.col("Zone"), F.lit("Unknown Zone"))
        )
    )
    .select(
        "PULocationID",
        "Borough",
        "Zone",
        "pickup_area",
        "trip_count"
    )
    .orderBy(F.desc("trip_count"))
    .limit(20)
)

# Save the 20 pickup zones with the highest trip counts.
save_csv(pickup_zones, "top_pickup_zones")


# 10. Identify the most frequently used dropoff zones.
# Apply the same lookup enrichment process to destination location identifiers.

dropoff_counts = (
    trips
    .filter(F.col("DOLocationID").isNotNull())
    .groupBy("DOLocationID")
    .agg(F.count("*").alias("trip_count"))
)

# Add borough and zone descriptions to the aggregated dropoff locations.
dropoff_zones = (
    dropoff_counts
    .join(
        zones,
        dropoff_counts.DOLocationID == zones.LocationID,
        "left"
    )
    .withColumn(
        "dropoff_area",
        F.concat_ws(
            " - ",
            F.coalesce(F.col("Borough"), F.lit("Unknown")),
            F.coalesce(F.col("Zone"), F.lit("Unknown Zone"))
        )
    )
    .select(
        "DOLocationID",
        "Borough",
        "Zone",
        "dropoff_area",
        "trip_count"
    )
    .orderBy(F.desc("trip_count"))
    .limit(20)
)

# Save the 20 dropoff zones with the highest trip counts.
save_csv(dropoff_zones, "top_dropoff_zones")


# 11. Aggregate trips by passenger count.
# This distribution provides an overview of passenger occupancy patterns.

passengers = (
    trips
    .groupBy("passenger_count")
    .agg(F.count("*").alias("trip_count"))
    .orderBy("passenger_count")
)

save_csv(passengers, "passenger_distribution")


# 12. Generate a general data quality summary for the complete dataset.
# Support both array-based and string-based representations of quality flags.

quality_type = df.schema["quality_flags"].dataType

if isinstance(quality_type, ArrayType):
    # An array contains quality issues when it has at least one element.
    has_flags = F.size(F.col("quality_flags")) > 0
else:
    # Normalize string-based flags and exclude empty or explicitly clean values.
    flags_text = F.trim(
        F.col("quality_flags").cast("string")
    )

    has_flags = (
        F.col("quality_flags").isNotNull()
        & (~flags_text.isin("", "[]", "null", "OK"))
    )

# Count total, eligible, ineligible, and flagged records.
quality_summary = df.agg(
    F.count("*").alias("total_records"),

    F.sum(
        F.when(
            F.col("is_core_analysis_eligible") == True,
            1
        ).otherwise(0)
    ).alias("eligible_records"),

    F.sum(
        F.when(
            F.col("is_core_analysis_eligible") == False,
            1
        ).otherwise(0)
    ).alias("ineligible_records"),

    F.sum(
        F.when(has_flags, 1).otherwise(0)
    ).alias("records_with_quality_flags")
)

save_csv(quality_summary, "data_quality_summary")


# 13. Count individual quality flags across the dataset.
# Handle array and string representations separately to preserve their structure.

if isinstance(quality_type, ArrayType):

    # Expand array elements so that each individual quality flag can be counted.
    flag_counts = (
        df.select(
            F.explode_outer("quality_flags").alias("quality_flag")
        )
        .filter(F.col("quality_flag").isNotNull())
        .groupBy("quality_flag")
        .agg(F.count("*").alias("record_count"))
        .orderBy(F.desc("record_count"))
    )

else:

    # Group records by their string-based quality flag values.
    flag_counts = (
        df.filter(has_flags)
        .groupBy(
            F.col("quality_flags").cast("string").alias("quality_flag")
        )
        .agg(F.count("*").alias("record_count"))
        .orderBy(F.desc("record_count"))
    )

# Export the individual quality flag counts for dashboard visualization.
save_csv(flag_counts, "quality_flag_counts")


# 14. Print the final analytics summary and release Spark resources.

print("\n======================================")
print("ALL SPARK ANALYTICS COMPLETED")
print("Eligible trips:", eligible_count)
print("Financially valid trips:", financial_count)
print("Excluded financial records:", eligible_count - financial_count)
print("======================================")

spark.stop()
