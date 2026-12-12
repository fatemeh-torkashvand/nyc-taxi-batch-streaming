
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("NYC_Taxi_Initial_Data_Inspection")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

taxi_path = "/opt/project/data/raw/yellow_tripdata_2024-01.parquet"
zones_path = "/opt/project/data/raw/taxi_zone_lookup.csv"

print("\n" + "=" * 70)
print("NYC YELLOW TAXI - INITIAL DATA INSPECTION")
print("=" * 70)

# Read taxi trips data
taxi_df = spark.read.parquet(taxi_path)

print("\n[1] DATASET SCHEMA")
taxi_df.printSchema()

print("\n[2] COLUMN NAMES")
for index, column in enumerate(taxi_df.columns, start=1):
    print(f"{index}. {column}")

print("\n[3] DATASET DIMENSIONS")
row_count = taxi_df.count()
column_count = len(taxi_df.columns)

print(f"Total rows: {row_count:,}")
print(f"Total columns: {column_count}")

print("\n[4] FIRST 10 RECORDS")
taxi_df.show(10, truncate=False)

print("\n[5] BASIC NUMERICAL STATISTICS")
numeric_columns = [
    field.name
    for field in taxi_df.schema.fields
    if field.dataType.typeName() in
    ["integer", "long", "float", "double", "decimal"]
]

if numeric_columns:
    taxi_df.select(*numeric_columns).describe().show(truncate=False)

print("\n[6] PICKUP AND DROPOFF DATE RANGE")

if "tpep_pickup_datetime" in taxi_df.columns:
    taxi_df.select(
        F.min("tpep_pickup_datetime").alias("earliest_pickup"),
        F.max("tpep_pickup_datetime").alias("latest_pickup")
    ).show(truncate=False)

if "tpep_dropoff_datetime" in taxi_df.columns:
    taxi_df.select(
        F.min("tpep_dropoff_datetime").alias("earliest_dropoff"),
        F.max("tpep_dropoff_datetime").alias("latest_dropoff")
    ).show(truncate=False)

# Read taxi zone lookup
print("\n[7] TAXI ZONE LOOKUP INSPECTION")

zones_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(zones_path)
)

zones_df.printSchema()

print(f"Zone lookup rows: {zones_df.count():,}")
zones_df.show(10, truncate=False)

print("\n[8] INSPECTION COMPLETED")
print("=" * 70)

spark.stop()
