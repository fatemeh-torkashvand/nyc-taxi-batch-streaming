
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Initialize a Spark session for validating financial fields in taxi trip records.
spark = (
    SparkSession.builder
    .appName("Taxi_Financial_Validation")
    .getOrCreate()
)

# Suppress informational Spark logs to keep validation results readable.
spark.sparkContext.setLogLevel("ERROR")

# Load the original January 2024 taxi trip dataset.
df = spark.read.parquet(
    "/opt/project/data/raw/yellow_tripdata_2024-01.parquet"
)

# Count all records to provide context for the financial validation results.
total = df.count()

# Define the financial columns included in the validation process.
financial_cols = [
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

# Display the dataset size before examining financial data quality.
print("\nFINANCIAL DATA OVERVIEW")
print("=" * 55)
print(f"Total records: {total:,}")

# Count negative, zero, and missing values separately for each financial column.
# Negative values are reported for inspection and are not automatically classified as errors.
print("\nNEGATIVE AND ZERO VALUES")
print("=" * 55)

for col_name in financial_cols:
    negative = df.filter(F.col(col_name) < 0).count()
    zero = df.filter(F.col(col_name) == 0).count()
    missing = df.filter(F.col(col_name).isNull()).count()

    print(
        f"{col_name:25} "
        f"negative={negative:>9,} | "
        f"zero={zero:>9,} | "
        f"missing={missing:>9,}"
    )

# Calculate minimum and maximum values for each financial column.
# These statistics help identify unusually low or high recorded amounts.
print("\nFINANCIAL STATISTICS")
print("=" * 55)

df.select(
    *[
        F.round(F.min(c), 2).alias(f"{c}_min")
        for c in financial_cols
    ],
    *[
        F.round(F.max(c), 2).alias(f"{c}_max")
        for c in financial_cols
    ]
).show(truncate=False)

# Calculate approximate percentiles to examine the distribution of financial values.
print("\nFINANCIAL PERCENTILES")
print("=" * 55)

percentiles = df.approxQuantile(
    financial_cols,
    [0.01, 0.50, 0.95, 0.99, 0.999],
    0.0001
)

# Display the calculated percentile values for each financial column.
for col_name, values in zip(financial_cols, percentiles):
    formatted = ", ".join(f"{v:.2f}" for v in values)
    print(f"{col_name:25}: {formatted}")

# Define the individual fare components used to validate total_amount.
components = [
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "congestion_surcharge",
    "Airport_fee"
]

# Include only records where total_amount and every fare component are available.
# This prevents missing values from affecting the consistency calculation.
print("\nTOTAL AMOUNT CONSISTENCY CHECK")
print("=" * 55)

complete_condition = F.col("total_amount").isNotNull()

for c in components:
    complete_condition = complete_condition & F.col(c).isNotNull()

complete_df = df.filter(complete_condition)

# Calculate the sum of the individual financial components for each eligible record.
component_sum = sum(F.col(c) for c in components)

# Compare the calculated component sum with the recorded total amount.
# The difference is rounded to two decimal places for monetary comparison.
checked_df = complete_df.withColumn(
    "calculated_total",
    component_sum
).withColumn(
    "difference",
    F.round(F.col("total_amount") - F.col("calculated_total"), 2)
)

# Count records included in the total amount consistency check.
checked_count = checked_df.count()

print(f"Records eligible for consistency check: {checked_count:,}")

# Count records where the absolute difference exceeds the two-cent tolerance.
mismatch_count = checked_df.filter(
    F.abs(F.col("difference")) > 0.02
).count()

print(f"Difference greater than $0.02: {mismatch_count:,}")

# Display records with the largest absolute differences for further inspection.
print("\nLARGEST FINANCIAL DIFFERENCES")
print("=" * 55)

checked_df.select(
    "fare_amount",
    "total_amount",
    "calculated_total",
    "difference"
).orderBy(
    F.desc(F.abs(F.col("difference")))
).show(10, truncate=False)

# Display sample records with negative fare amounts.
# These values are flagged for review without assuming they are necessarily invalid.
print("\nNEGATIVE FARE EXAMPLES")
print("=" * 55)

df.filter(
    F.col("fare_amount") < 0
).select(
    "tpep_pickup_datetime",
    "fare_amount",
    "total_amount",
    "payment_type",
    "trip_distance"
).show(10, truncate=False)

# Display sample records with negative total amounts for additional investigation.
print("\nNEGATIVE TOTAL AMOUNT EXAMPLES")
print("=" * 55)

df.filter(
    F.col("total_amount") < 0
).select(
    "tpep_pickup_datetime",
    "fare_amount",
    "total_amount",
    "payment_type",
    "trip_distance"
).show(10, truncate=False)

# Indicate that the financial validation process has finished.
print("\nFINANCIAL VALIDATION COMPLETED")

# Stop the Spark session and release its resources.
spark.stop()
