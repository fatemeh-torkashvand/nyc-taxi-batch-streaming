
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, LongType
)

# Define the Kafka broker address and the topic used for taxi trip messages.
KAFKA_SERVER = "kafka:9092"
KAFKA_TOPIC = "taxi-trips"

# Initialize Spark for processing Kafka messages with Structured Streaming.
spark = (
    SparkSession.builder
    .appName("TaxiStructuredStreaming")
    .getOrCreate()
)

# Reduce Spark log output to warnings to make streaming results easier to monitor.
spark.sparkContext.setLogLevel("WARN")

# Define the expected structure and data types of incoming JSON taxi records.
# Nullable fields allow the schema to handle records with missing values.
schema = StructType([
    StructField("tpep_pickup_datetime", StringType(), True),
    StructField("tpep_dropoff_datetime", StringType(), True),
    StructField("passenger_count", DoubleType(), True),
    StructField("trip_distance", DoubleType(), True),
    StructField("PULocationID", LongType(), True),
    StructField("DOLocationID", LongType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("trip_duration_seconds", LongType(), True)
])

try:
    print("Connecting to Kafka...")

    # Create a streaming DataFrame from the configured Kafka topic.
    # Start reading from the earliest available offset.
    # Limit each processing trigger to 2,000 Kafka messages.
    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 2000)
        .load()
    )

    # Convert the Kafka message value from binary to a JSON string.
    # Parse each message using the predefined schema and expand its fields.
    # Exclude records that do not contain a pickup location identifier.
    trips = (
        kafka_stream
        .select(
            F.from_json(
                F.col("value").cast("string"),
                schema
            ).alias("trip")
        )
        .select("trip.*")
        .filter(F.col("PULocationID").isNotNull())
    )

    # Aggregate streaming trips by pickup location.
    # Calculate the number of trips and the total recorded amount per zone.
    # Sort the results by trip volume in descending order.
    zone_metrics = (
        trips
        .groupBy("PULocationID")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue")
        )
        .orderBy(F.desc("trip_count"))
    )

    # Configure the streaming query to display the complete aggregation.
    # Use a checkpoint directory to maintain streaming progress information.
    # Refresh the console output every five seconds.
    query = (
        zone_metrics.writeStream
        .outputMode("complete")
        .format("console")
        .option("truncate", "false")
        .option("numRows", 20)
        .option("checkpointLocation", "/tmp/taxi-streaming-checkpoint")
        .trigger(processingTime="5 seconds")
        .start()
    )

    # Display the active streaming status and the Kafka topic being consumed.
    print("Spark Structured Streaming is running.")
    print("Reading topic:", KAFKA_TOPIC)

    # Keep the application running until the streaming query is terminated.
    query.awaitTermination()

except KeyboardInterrupt:
    # Handle a manual interruption without treating it as an unexpected failure.
    print("Streaming stopped by user.")

finally:
    # Stop the Spark session and release its resources when execution ends.
    spark.stop()
