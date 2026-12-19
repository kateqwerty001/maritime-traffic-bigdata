"""Periodic bounded Kafka -> existing RAW and CURATED tables.

Uses the project's exact schemas and cleaning functions. One durable checkpoint
per topic, availableNow, and a deterministic file publisher. Initial boundary
is latest (the existing imported archive is not replayed). Subsequent starts
resume offsets, even following a failed copy.
"""
import argparse
from uuid import uuid4
from pyspark.sql import SparkSession, functions as F
from pyspark import StorageLevel
from common.config import HDFS
from raw_ingest import SCHEMAS, TOPIC_CONFIG
from curate import STREAMS
from streaming.ml_io import filesystem, publish, write_json
from streaming.production_io import register_table, publish_table

ROOT = f"{HDFS}/checkpoints/maritime_archive_v1"
RAW = f"{HDFS}/datalake/raw"
CUR = f"{HDFS}/datalake/curated"


def archive_batch(df, batch_id, topic, table, curate_fn):
    spark = df.sparkSession
    base = f"{ROOT}/commits/{topic}"
    dest = f"{base}/{int(batch_id)}"
    P, fs = filesystem(spark, dest)
    if fs.exists(P(dest + "/_PUBLISHED")):
        print(f"[archive] {topic}[{batch_id}] already published", flush=True)
        return
    if not fs.exists(P(dest)):
        staging = f"{base}/_staging_{uuid4().hex}"
        fs.mkdirs(P(staging))
        raw = (df.select(F.col("key").cast("string").alias("kafka_key"),
                        F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                        F.col("timestamp").alias("kafka_ts"), F.col("value").cast("string").alias("value_json"))
               .withColumn("data", F.from_json("value_json", SCHEMAS[topic]))
               .select("data.*", "value_json", "kafka_key", "kafka_partition", "kafka_offset", "kafka_ts")
               .withColumn("ingest_ts", F.current_timestamp())
               .withColumn("dt", F.date_format("kafka_ts", "yyyy-MM-dd"))
               .withColumn("hour", F.date_format("kafka_ts", "HH")))
        parts = TOPIC_CONFIG[topic]["partition_by"]
        if "hour" not in parts:
            raw = raw.drop("hour")
        raw = raw.persist(StorageLevel.DISK_ONLY)
        try:
            n = raw.count()
            raw.coalesce(2).write.mode("errorifexists").partitionBy(*parts).parquet(staging + "/raw")
            curate_fn(raw).coalesce(2).write.mode("errorifexists").partitionBy("dt").parquet(staging + "/curated")
            write_json(fs, P, staging + "/meta.json", {"topic": topic, "batch_id": int(batch_id), "raw_rows": n})
            publish(fs, P, staging, dest)
        finally:
            raw.unpersist()
            if fs.exists(P(staging)):
                fs.delete(P(staging), True)
    prefix = f"archive-v1-{topic}-{int(batch_id):012d}"
    nr = publish_table(spark, dest + "/raw", f"{RAW}/{topic}", prefix)
    nc = publish_table(spark, dest + "/curated", f"{CUR}/{table}", prefix)
    fs.create(P(dest + "/_PUBLISHED"), False).close()
    # Only the temporary source copies are removed, never table files or offsets.
    for name in ("raw", "curated"):
        fs.delete(P(dest + "/" + name), True)
    print(f"[archive] {topic}[{batch_id}] RAW files={nr} CURATED files={nc}", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--adopt-existing-archive", action="store_true")
    args = p.parse_args()
    spark = (SparkSession.builder.appName("maritime_periodic_archive")
             .config("spark.hadoop.fs.defaultFS", HDFS)
             .config("spark.hadoop.dfs.replication", "1")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        # Validate/prepare all destinations before creating any new offsets.
        for topic, table, _ in STREAMS:
            register_table(spark, f"{RAW}/{topic}", args.adopt_existing_archive)
            register_table(spark, f"{CUR}/{table}", args.adopt_existing_archive)
        for topic, table, fn in STREAMS:
            source = (spark.readStream.format("kafka")
                      .option("kafka.bootstrap.servers", "kafka:9092").option("subscribe", topic)
                      .option("startingOffsets", "latest").option("failOnDataLoss", "true")
                      .option("maxOffsetsPerTrigger", 50000).load())
            def consume(df, bid, topic=topic, table=table, fn=fn):
                archive_batch(df, bid, topic, table, fn)
            q = (source.writeStream.foreachBatch(consume)
                 .option("checkpointLocation", f"{ROOT}/offsets/{topic}")
                 .trigger(availableNow=True).start())
            q.awaitTermination()
            print(f"[archive] caught up: {topic}", flush=True)
        print("[archive] cycle complete", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
