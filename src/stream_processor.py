"""Real-time stream processing with Kafka and Spark Streaming."""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, count
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
import json


class StreamProcessor:
    """Processes real-time streaming data from Kafka."""

    def __init__(self, app_name="StreamProcessor", master="local[*]"):
        self.spark = SparkSession.builder \
            .appName(app_name) \
            .master(master) \
            .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0") \
            .getOrCreate()

    def define_schema(self):
        """Define the schema for incoming streaming events."""
        return StructType([
            StructField("event_id", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("action", StringType(), True),
            StructField("timestamp", TimestampType(), True),
            StructField("value", DoubleType(), True),
        ])

    def read_kafka_stream(self, brokers, topics):
        """
        Read streaming data from Kafka.

        Args:
            brokers: Kafka bootstrap servers
            topics: List of Kafka topics to subscribe
        """
        schema = self.define_schema()
        
        df = self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", brokers) \
            .option("subscribe", ",".join(topics)) \
            .option("startingOffsets", "latest") \
            .load()

        # Parse JSON from Kafka value
        return df.selectExpr("CAST(value AS STRING) as json") \
            .select(from_json(col("json"), schema).alias("data")) \
            .select("data.*")

    def aggregate_by_window(self, df, window_duration="10 minutes", slide_duration="5 minutes"):
        """
        Aggregate streaming data by tumbling windows.

        Args:
            df: Streaming DataFrame
            window_duration: Window duration
            slide_duration: Slide duration
        """
        return df.groupBy(
            window(to_timestamp("timestamp"), window_duration, slide_duration),
            col("action")
        ).agg(
            count("*").alias("event_count"),
            count("user_id").alias("unique_users")
        ).withWatermark("timestamp", "2 minutes")

    def write_to_sink(self, df, sink_type="console", output_path=None):
        """
        Write streaming results to a sink.

        Args:
            df: Streaming DataFrame with aggregations
            sink_type: Output sink type (console, parquet, kafka)
            output_path: Path for file-based sinks
        """
        if sink_type == "console":
            query = df.writeStream \
                .outputMode("complete") \
                .format("console") \
                .option("truncate", "false") \
                .start()
        elif sink_type == "parquet" and output_path:
            query = df.writeStream \
                .outputMode("append") \
                .format("parquet") \
                .option("path", output_path) \
                .option("checkpointLocation", f"{output_path}/checkpoints") \
                .partitionBy("window") \
                .start()
        
        query.awaitTermination()
        return query
