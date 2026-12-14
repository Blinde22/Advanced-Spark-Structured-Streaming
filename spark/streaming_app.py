# Write your streaming app code here

from curses import window
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, when, lit,
    window, session_window
)
from schema import event_schema


def main():
    spark = (
        SparkSession.builder
        .appName("AdvancedSparkStreaming")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    # Read raw JSON messages from Kafka
    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", "sensor-events")
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr("CAST(value AS STRING) AS raw_json")
    )

    # Parse JSON using our schema
    parsed_df = raw_df.withColumn(
        "data", from_json(col("raw_json"), event_schema)
    )

    # Extract fields and convert event time
    events_df = parsed_df.select(
        "raw_json",
        col("data").alias("parsed"),
        col("data.device_id").alias("device_id"),
        col("data.event_time").alias("event_time"),
        col("data.temperature").alias("temperature"),
        col("data.country").alias("country")
    ).withColumn(
        "timestamp",
        to_timestamp(
            col("event_time"),
            "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"
        )
    )

    # Validate events and explain rejection
    checked_df = events_df.withColumn(
        "rejection_reason",
        when(col("parsed").isNull(), "Invalid JSON")
        .when(
            col("device_id").isNull() |
            (col("device_id") == ""),
            "Missing device ID"
        )
        .when(col("timestamp").isNull(), "Invalid event time")
        .when(
            (col("temperature") < -50) |
            (col("temperature") > 60),
            "Temperature out of range"
        )
        .otherwise(lit(None).cast("string"))
    )

    # Separate valid and invalid records
    valid_df = checked_df.filter(
        col("rejection_reason").isNull()
    ).select("device_id", "timestamp", "temperature", "country")

    # Task 2: Event Time & Watermark
    watermarked_df = valid_df.withWatermark(
        "timestamp",
        "10 minutes"
    )

    invalid_df = checked_df.filter(
        col("rejection_reason").isNotNull()
    ).select("raw_json", "rejection_reason")


    # Task 3A: Tumbling Window - 5 minutes
    tumbling_df = (
        watermarked_df
        .groupBy(
            window(col("timestamp"), "5 minutes"),
            col("device_id")
        )
        .count()
    )

    tumbling_query = (
        tumbling_df.writeStream
        .format("console")
        .outputMode("complete")
        .option("truncate", False)
        .option("numRows", 100)
        .option("checkpointLocation", "/tmp/advanced-tumbling-checkpoint")
        .start()
    )

    # Task 3B: Sliding Window - 5 minutes, slide every 1 minute
    sliding_df = (
        watermarked_df
        .groupBy(
            window(col("timestamp"), "5 minutes", "1 minute"),
            col("device_id")
        )
        .count()
    )

    sliding_query = (
        sliding_df.writeStream
        .format("console")
        .outputMode("complete")
        .option("truncate", False)
        .option("numRows", 100)
        .option("checkpointLocation", "/tmp/advanced-sliding-checkpoint")
        .start()
    )

    # Task 3C: Session Window - 2-minute inactivity gap
    session_df = (
        watermarked_df
        .groupBy(
            session_window(col("timestamp"), "2 minutes"),
            col("device_id")
        )
        .count()
    )

    session_query = (
        session_df.writeStream
        .format("console")
        .outputMode("complete")
        .option("truncate", False)
        .option("numRows", 100)
        .option("checkpointLocation", "/tmp/advanced-session-checkpoint")
        .start()
    )


    # Display valid events
    valid_query = (
        valid_df.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .option("checkpointLocation", "/tmp/advanced-valid-checkpoint")
        .start()
    )

    # Display rejected events separately
    invalid_query = (
        invalid_df.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .option("checkpointLocation", "/tmp/advanced-invalid-checkpoint")
        .start()
    )

    try:
        print("Streaming validation started", flush=True)
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Stopping Spark...", flush=True)
        
    finally:
        print("Stopping Spark...", flush=True)
        session_query.stop()
        sliding_query.stop()
        tumbling_query.stop()
        valid_query.stop()
        invalid_query.stop()
        spark.stop()
        print("Finished!", flush=True)


if __name__ == "__main__":
    main()
