import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DoubleType, IntegerType, LongType, StringType,
    StructField, StructType,
)

SCHEMAS = {
    "marine_weather": StructType([
        StructField("station_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("wave_height", DoubleType(), True),
        StructField("wave_direction", DoubleType(), True),
        StructField("wave_period", DoubleType(), True),
        StructField("ocean_current_velocity", DoubleType(), True),
        StructField("ocean_current_direction", DoubleType(), True),
        StructField("sea_surface_temperature", DoubleType(), True),
        StructField("sea_level_height_msl", DoubleType(), True),
    ]),
    "ais_vessel_positions": StructType([
        StructField("MessageType", StringType(), True),
        StructField("MMSI", StringType(), True),
        StructField("ShipName", StringType(), True),
        StructField("time_utc", StringType(), True),
        StructField("MessageID", IntegerType(), True),
        StructField("RepeatIndicator", IntegerType(), True),
        StructField("NavigationalStatus", IntegerType(), True),
        StructField("RateOfTurn", DoubleType(), True),
        StructField("Sog", DoubleType(), True),
        StructField("PositionAccuracy", BooleanType(), True),
        StructField("Longitude", DoubleType(), True),
        StructField("Latitude", DoubleType(), True),
        StructField("Cog", DoubleType(), True),
        StructField("TrueHeading", IntegerType(), True),
        StructField("Timestamp", IntegerType(), True),
        StructField("SpecialManoeuvreIndicator", IntegerType(), True),
    ]),
    "ais_vessel_static": StructType([
        StructField("MessageType", StringType(), True),
        StructField("MMSI", StringType(), True),
        StructField("ShipName", StringType(), True),
        StructField("time_utc", StringType(), True),
        StructField("ImoNumber", LongType(), True),
        StructField("CallSign", StringType(), True),
        StructField("Type", IntegerType(), True),
        StructField("Destination", StringType(), True),
        StructField("MaximumStaticDraught", DoubleType(), True),
        StructField("DimensionA", IntegerType(), True),
        StructField("DimensionB", IntegerType(), True),
        StructField("DimensionC", IntegerType(), True),
        StructField("DimensionD", IntegerType(), True),
        StructField("EtaDay", IntegerType(), True),
        StructField("EtaMonth", IntegerType(), True),
        StructField("EtaHour", IntegerType(), True),
        StructField("EtaMinute", IntegerType(), True),
    ]),
    "meteoalarm_hazards": StructType([
        StructField("alert_id", StringType(), True),
        StructField("alert_updated", StringType(), True),
        StructField("cap_link", StringType(), True),
        StructField("cap_status", StringType(), True),
        StructField("cap_msg_type", StringType(), True),
        StructField("cap_event", StringType(), True),
        StructField("cap_severity", StringType(), True),
        StructField("cap_onset", StringType(), True),
        StructField("cap_expires", StringType(), True),
        StructField("cap_area_desc", StringType(), True),
        StructField("cap_geocode", StringType(), True),
        StructField("cap_polygon", StringType(), True),
    ]),
}

# We have for now selected a small territory of interest, so we can keep the data in a single partition, even though the created kafka topic have partitions to 4, 5 for ships and weather data accordingly.
TOPIC_CONFIG = {
    "ais_vessel_positions": {"trigger": "30 minutes", "partition_by": ["dt"],         "files_per_batch": 1, "max_offsets": 500000},
    "marine_weather":       {"trigger": "30 minutes", "partition_by": ["dt", "hour"], "files_per_batch": 1, "max_offsets": 500000},
    "ais_vessel_static":    {"trigger": "30 minutes", "partition_by": ["dt"],         "files_per_batch": 1, "max_offsets": 500000},
    # "nasa_hazards":         {"trigger": "60 minutes", "partition_by": ["dt"],         "files_per_batch": 1, "max_offsets": 500000},
    "meteoalarm_hazards":   {"trigger": "60 minutes", "partition_by": ["dt"],         "files_per_batch": 1, "max_offsets": 500000},
}

HDFS = "hdfs://namenode:9000"


def build_query(spark, topic, mode, trigger_override):
    cfg = TOPIC_CONFIG[topic]

    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", cfg["max_offsets"])
        .load()
    )

    base = stream.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.col("value").cast("string").alias("value_json"),
    )

    # NASA hazards removed from the pipeline
    # if topic == "nasa_hazards":
    #     parsed = base.select(
    #         F.coalesce(F.col("kafka_key"), F.get_json_object(F.col("value_json"), "$.id")).alias("event_id"),
    #         "value_json", "kafka_key", "kafka_partition", "kafka_offset", "kafka_ts",
    #     )
    # else:
    parsed = (
        base.withColumn("data", F.from_json(F.col("value_json"), SCHEMAS[topic]))
        .select("data.*", "value_json", "kafka_key", "kafka_partition", "kafka_offset", "kafka_ts")
    )

    final = (
        parsed
        .withColumn("ingest_ts", F.current_timestamp())
        .withColumn("dt", F.date_format(F.col("kafka_ts"), "yyyy-MM-dd"))
        .withColumn("hour", F.date_format(F.col("kafka_ts"), "HH"))
        .coalesce(cfg["files_per_batch"])
    )
    if "hour" not in cfg["partition_by"]:
        final = final.drop("hour")

    writer = (
        final.writeStream.format("parquet")
        .option("path", f"{HDFS}/datalake/raw/{topic}")
        .option("checkpointLocation", f"{HDFS}/checkpoints/raw_{topic}")
        .option("compression", "snappy")
        .partitionBy(*cfg["partition_by"])
        .outputMode("append")
        .queryName(f"raw_{topic}")
    )

    if mode == "once":
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime=trigger_override or cfg["trigger"]).start()


def main():
    parser = argparse.ArgumentParser(description="Kafka -> HDFS RAW Parquet ingestion (no cleaning)")
    parser.add_argument("--topics", nargs="+", default=list(TOPIC_CONFIG), choices=list(TOPIC_CONFIG))
    parser.add_argument("--mode", default="stream", choices=["stream", "once"])
    parser.add_argument("--trigger", default=None, help='override for all topics, e.g. "2 minutes" for tests')
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("raw_ingest")
        .config("spark.hadoop.fs.defaultFS", HDFS)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    queries = [build_query(spark, t, args.mode, args.trigger) for t in args.topics]

    if args.mode == "once":
        for q in queries:
            q.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()
    spark.stop()


if __name__ == "__main__":
    main()