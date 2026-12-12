
import json
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from kafka import KafkaProducer

INPUT_PATH = "/opt/project/data/cleaned/yellow_tripdata_2024-01_prepared.parquet"
KAFKA_TOPIC = "taxi-trips"
KAFKA_SERVER = "kafka:9092"
MAX_RECORDS = 10000

spark = (
    SparkSession.builder
    .appName("TaxiKafkaProducer")
    .getOrCreate()
)

producer = None

try:
    print("Reading prepared taxi data...")

    df = spark.read.parquet(INPUT_PATH)

    eligible = (
        df.filter(F.col("is_core_analysis_eligible") == True)
        .select(
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "passenger_count",
            "trip_distance",
            "PULocationID",
            "DOLocationID",
            "total_amount",
            "trip_duration_seconds"
        )
        .limit(MAX_RECORDS)
    )

    records = eligible.toJSON().collect()
    print("Records prepared:", len(records))

    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_SERVER],
        value_serializer=lambda value: value.encode("utf-8"),
        acks="all",
        retries=5
    )

    futures = []

    for record in records:
        futures.append(
            producer.send(KAFKA_TOPIC, value=record)
        )

    producer.flush()

    for future in futures:
        future.get(timeout=30)

    print("Successfully sent records:", len(futures))
    print("Kafka topic:", KAFKA_TOPIC)

except Exception as error:
    print("Producer error:", str(error))
    raise

finally:
    if producer is not None:
        producer.close()

    spark.stop()
