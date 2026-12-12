# NYC Taxi Batch and Streaming Analytics

A data engineering project that processes NYC TLC Yellow Taxi trip data from January 2024. It uses PySpark and Hadoop for batch analysis, replays a sample of historical trips through Kafka and Spark Structured Streaming, and presents batch analytics in a Streamlit dashboard.

**Stack** — PySpark, Hadoop HDFS, Hadoop MapReduce, Hadoop Streaming, Apache Kafka, Spark Structured Streaming, Streamlit, Plotly, Docker Compose

## Batch Processing

1. **Explore and validate.** Read the trip Parquet dataset and the Taxi Zone Lookup CSV. Inspect the schema, missing values, exact duplicates, trip timestamps, durations, distances, and financial fields.
2. **Prepare and store.** Compute trip duration and add `quality_flags` and `is_core_analysis_eligible` to the prepared dataset. Preserve flagged rows and use the eligibility field when selecting records for core analysis. Store the prepared Parquet dataset in HDFS at `/taxi/data/cleaned/yellow_tripdata_2024-01_prepared.parquet/`.
3. **Count pickups by zone.** Export eligible pickup location IDs to HDFS and count trips per zone with Hadoop MapReduce. Repeat the count using Hadoop Streaming with a Python mapper and reducer. The sorted results matched in the reported comparison.
4. **Analyze with Spark.** Read the prepared Parquet directly from HDFS. Calculate daily and hourly trip counts, pickup and drop-off rankings, passenger-count distributions, fare metrics, and data quality summaries. Join zone IDs to names using the lookup CSV and write results to `data/analytics/`.

## Streaming Replay

The producer selects up to 10,000 eligible trips from the prepared historical data and publishes them as JSON to the `taxi-trips` Kafka topic. Spark Structured Streaming reads from the earliest offset in the documented run, parses the messages using an explicit schema, and processes up to 2,000 input records per micro-batch. It filters out records with no pickup location, groups by `PULocationID`, and prints trip counts and total recorded amounts to the console.

## Dashboard

The Streamlit dashboard uses Plotly to visualize the Spark batch outputs. It shows trip KPIs, daily and hourly volumes, top pickup and drop-off zones, passenger counts, financial validation, and data quality flags.

## Reported Results

| Check | Result |
| --- | --- |
| Raw trip dataset | 2,964,624 rows and 19 columns. |
| Pickup IDs exported for MapReduce | 2,963,720 records. |
| Hadoop output comparison | MapReduce and Hadoop Streaming produced identical sorted pickup counts. |
| Kafka replay | 10,000 messages published and processed in five micro-batches of 2,000 records each. |

## Main Files

| Path | Purpose |
| --- | --- |
| `docker-compose.yml` | Runs the Hadoop, Spark, and Kafka services. |
| `scripts/01_data_exploration.py`, `scripts/02_data_quality_analysis.py`, `scripts/03_data_preprocessing.py` | Profile the source data and prepare the flagged Parquet dataset. |
| `scripts/11_mapreduce_input_export.py`, `scripts/12_hdfs_spark_test.py` | Export pickup IDs and verify that Spark can read the prepared data from HDFS. |
| `scripts/mapper.py`, `scripts/reducer.py` | Python mapper and reducer for the Hadoop Streaming job. |
| `scripts/13_spark_analytics.py` | Generates the batch analytics used by the dashboard. |
| `scripts/14_kafka_producer.py`, `scripts/15_spark_streaming.py` | Publish and consume the historical trip replay. |
| `run_dashboard.sh` | Launches the Streamlit dashboard. |

## Local Execution

From the project root, validate the Compose configuration and start the services.

```bash
docker compose config -q
docker compose up -d
docker compose ps
```

With the source files in `data/raw/`, run the PySpark scripts in the `taxi-pyspark` container. For example, launch the source exploration with:

```bash
docker exec taxi-pyspark /opt/spark/bin/spark-submit \
  /opt/project/scripts/01_data_exploration.py
```

After writing the prepared Parquet to HDFS, run the batch jobs. To run the streaming replay, create the `taxi-trips` topic, run the producer, and start the Spark consumer with the Kafka connector used in the project.

```bash
docker exec taxi-pyspark /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/spark-ivy \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 \
  /opt/project/scripts/15_spark_streaming.py
```

Once the batch results are in `data/analytics/` and the dashboard dependencies are installed, launch the dashboard.

```bash
./run_dashboard.sh
```
