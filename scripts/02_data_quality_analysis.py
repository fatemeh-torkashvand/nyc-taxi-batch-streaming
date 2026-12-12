
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Taxi_Data_Quality_Report")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Load the raw NYC Yellow Taxi dataset.
path = "/opt/project/data/raw/yellow_tripdata_2024-01.parquet"
df = spark.read.parquet(path)

# Calculate the total number of records for quality assessment.
total_rows = df.count()

print("\n" + "=" * 65)
print("       NYC TAXI - DATA QUALITY SUMMARY")
print("=" * 65)

print(f"\nTotal records : {total_rows:,}")
print(f"Total columns : {len(df.columns)}")

# 1. Analyze missing values across all dataset columns.
print("\n[1] MISSING VALUES")
print("-" * 65)

null_data = []

# Count null values and calculate their percentage for each column.
for column in df.columns:
    count = df.filter(F.col(column).isNull()).count()
    percentage = (count / total_rows) * 100

    null_data.append((column, count, percentage))

# Sort columns by missing value count in descending order.
null_data.sort(key=lambda x: x[1], reverse=True)

# Display missing value statistics for each column.
for column, count, percentage in null_data:
    print(
        f"{column:30s} "
        f"Nulls: {count:10,} "
        f"({percentage:6.2f}%)"
    )

# 2. Identify exact duplicate records across all columns.
print("\n[2] DUPLICATE ANALYSIS")
print("-" * 65)

duplicate_count = (
    total_rows - df.dropDuplicates().count()
)

print(f"Exact duplicate rows: {duplicate_count:,}")

# 3. Examine numeric columns for unusually low or high values.
print("\n[3] NUMERIC EXTREMES")
print("-" * 65)

# Select columns with supported numeric data types.
numeric_columns = [
    field.name
    for field in df.schema.fields
    if field.dataType.typeName() in
    ["integer", "long", "float", "double", "decimal"]
]

# Calculate minimum and maximum values for each numeric column.
for column in numeric_columns:
    result = df.agg(
        F.min(column).alias("minimum"),
        F.max(column).alias("maximum")
    ).first()

    print(
        f"{column:30s} "
        f"Min: {str(result['minimum']):>12s} "
        f"Max: {str(result['maximum']):>12s}"
    )

# 4. Examine pickup and dropoff timestamp ranges.
print("\n[4] DATE RANGE CHECK")
print("-" * 65)

df.select(
    F.min("tpep_pickup_datetime").alias("minimum_pickup"),
    F.max("tpep_pickup_datetime").alias("maximum_pickup"),
    F.min("tpep_dropoff_datetime").alias("minimum_dropoff"),
    F.max("tpep_dropoff_datetime").alias("maximum_dropoff")
).show(truncate=False)

# 5. Calculate trip duration statistics using pickup and dropoff timestamps.
print("\n[5] TRIP DURATION ANALYSIS")
print("-" * 65)

df.select(
    (
        F.unix_timestamp("tpep_dropoff_datetime") -
        F.unix_timestamp("tpep_pickup_datetime")
    ).alias("duration_seconds")
).select(
    F.min("duration_seconds").alias("minimum_seconds"),
    F.max("duration_seconds").alias("maximum_seconds"),
    F.avg("duration_seconds").alias("average_seconds")
).show(truncate=False)

print("\n" + "=" * 65)
print("DATA QUALITY ASSESSMENT COMPLETED")
print("=" * 65)

spark.stop()
