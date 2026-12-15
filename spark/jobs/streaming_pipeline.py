import threading
from datetime import datetime, timedelta

import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType
import time
import logging

from pathlib import Path
import sys
from pyspark import cloudpickle

JOBS_DIR = str(Path(__file__).resolve().parent)  # /opt/spark-jobs/jobs
if JOBS_DIR not in sys.path:
    sys.path.insert(0, JOBS_DIR)

import streaming
import streaming.transformations
import streaming.hbase_sink

cloudpickle.register_pickle_by_value(streaming)
cloudpickle.register_pickle_by_value(streaming.transformations)
cloudpickle.register_pickle_by_value(streaming.hbase_sink)

from streaming.hbase_sink import ensure_table, write_to_hbase

from common.config import ENR, MAX_STATION_KM
from streaming.schemas import (
    AIS_POSITION_SCHEMA,
    AIS_STATIC_SCHEMA,
    MARINE_WEATHER_SCHEMA,
    METEOALARM_SCHEMA,
)
from streaming.transformations import (
    WX_COLS,
    ENRICHED_POS_SCHEMA,
    ALERT_VERSIONS_SCHEMA,
    STATION_ALERT_DIST_SCHEMA,
    AlertSpatialResolver,
    curate_positions,
    curate_static,
    curate_weather,
    curate_alerts,
    build_positions_with_static_stream,
    attach_stations,
    prepare_weather,
    mark_waiting_for_weather,
    enrich_core,
    compute_rolling_features,
    run_model_inference,
)

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
CHECKPOINT_DIR = "hdfs://namenode:9000/checkpoints/ais_streaming_job_v3"
STATIONS_PATH = "file:///opt/spark-jobs/jobs/streaming/stations.json"
NUTS_PATH = "file:///data/geo/NUTS_RG_20M_2024_3035.geojson"

SINK_PATH = f"{ENR}/ais_positions_stream"
PENDING_DIR = f"{CHECKPOINT_DIR}/_pending_positions"

WEATHER_BUFFER_MINUTES = 60 * 2
MAX_WEATHER_WAIT = timedelta(minutes=5)
WARMUP_TIMEOUT_S = 600

WX_SNAPSHOT_SCHEMA = StructType([
    StructField("station_id", StringType(), True),
    StructField("minute", TimestampType(), True),
    *[StructField(c, DoubleType(), True) for c in WX_COLS],
])
PENDING_SCHEMA = StructType([*ENRICHED_POS_SCHEMA.fields, StructField("_first_seen", TimestampType(), True)])

_wx_lock = threading.Lock()
_wx_buffer_pdf = pd.DataFrame(columns=[f.name for f in WX_SNAPSHOT_SCHEMA.fields])
_alert_resolver: AlertSpatialResolver = None
_stations_df = None

logger = logging.getLogger("weather_debug")


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("AIS-Maritime-Streaming-Pipeline")
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
        )
        .config("spark.sql.ui.explainMode", "formatted")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.driver.memory", "4g")
        .config("spark.executor.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def read_kafka_topic(spark: SparkSession, topic: str, schema):
    """Kafka -> parsed records + lineage."""
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("minPartitions", 1)
        .load()
        .select(
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingest_ts"),
            F.from_json(F.col("value").cast("string"), schema).alias("data"),
        )
        .select("kafka_partition", "kafka_offset", "kafka_timestamp", "ingest_ts", "data.*")
    )

def log_batch_info(name, batch_df, batch_id):
    logger.info(
        "[%s][%s] partitions=%s columns=%s",
        name,
        batch_id,
        batch_df.rdd.getNumPartitions(),
        batch_df.columns
    )


def update_weather_buffer(batch_df, batch_id: int):
    log_batch_info("WEATHER", batch_df, batch_id)
    global _wx_buffer_pdf

    started = time.time()

    wx_df = batch_df.select("station_id", "minute", *WX_COLS)
    newest = wx_df.agg(F.max("minute")).collect()[0][0]
    if newest is None:
        return
    with _wx_lock:
        if not _wx_buffer_pdf.empty:
            newest = max(newest, _wx_buffer_pdf["minute"].max().to_pydatetime())
    wx_df = wx_df.filter(F.col("minute") >= F.lit(newest - timedelta(minutes=WEATHER_BUFFER_MINUTES)))

    new_pdf = wx_df.toPandas()

    logger.info(
        "[WEATHER][%s] COLLECTED rows=%s elapsed=%.2fs",
        batch_id,
        len(new_pdf),
        time.time() - started
    )

    if new_pdf.empty:
        return

    new_pdf["minute"] = pd.to_datetime(new_pdf["minute"])

    with _wx_lock:
        old_rows = len(_wx_buffer_pdf)

        if _wx_buffer_pdf.empty:
            combined = new_pdf
        else:
            combined = pd.concat(
                [_wx_buffer_pdf, new_pdf],
                ignore_index=True
            )

        combined = combined.drop_duplicates(
            subset=["station_id", "minute"],
            keep="last"
        )

        max_minute = combined["minute"].max()

        cutoff = (
            max_minute
            - pd.Timedelta(minutes=WEATHER_BUFFER_MINUTES)
        )

        _wx_buffer_pdf = (
            combined[combined["minute"] >= cutoff]
            .reset_index(drop=True)
        )

        logger.info(
            "[WEATHER][%s] BUFFER old=%s incoming=%s "
            "combined=%s final=%s",
            batch_id,
            old_rows,
            len(new_pdf),
            len(combined),
            len(_wx_buffer_pdf)
        )

    logger.info(
        "[WEATHER][%s] END elapsed=%.2fs",
        batch_id,
        time.time() - started
    )

def update_alerts_buffer(batch_df, batch_id: int):
    log_batch_info("ALERTS", batch_df, batch_id)
    if batch_df.isEmpty() or _alert_resolver is None:
        return

    new_alerts_pdf = (
        batch_df
        .select(
            "alert_id", "alert_updated", "cap_msg_type", "cap_event",
            "cap_severity", "cap_onset", "cap_expires", "cap_geocode", "cap_polygon"
        )
        .toPandas()
    )
    if new_alerts_pdf.empty:
        return

    max_upd = pd.to_datetime(new_alerts_pdf["alert_updated"], errors="coerce").max()
    _alert_resolver.update(new_alerts_pdf, reference_time=max_upd)

def _hadoop_fs(spark):
    jvm = spark._jvm
    root = jvm.org.apache.hadoop.fs.Path(PENDING_DIR)
    return root.getFileSystem(spark._jsc.hadoopConfiguration()), root, jvm


def _pending_ids(spark):
    fs, root, _ = _hadoop_fs(spark)
    if not fs.exists(root):
        return []
    return sorted(int(s.getPath().getName()) for s in fs.listStatus(root)
                  if s.getPath().getName().isdigit())


def _read_pending(spark, batch_id):
    prev = [i for i in _pending_ids(spark) if i < batch_id]
    if not prev:
        return None
    return spark.read.schema(PENDING_SCHEMA).parquet(f"{PENDING_DIR}/{prev[-1]}")


def _write_pending(spark, batch_id, df):
    df.write.mode("overwrite").parquet(f"{PENDING_DIR}/{batch_id}")
    fs, _, jvm = _hadoop_fs(spark)
    for i in _pending_ids(spark):
        if i < batch_id - 1:
            fs.delete(jvm.org.apache.hadoop.fs.Path(f"{PENDING_DIR}/{i}"), True)


def process_positions_batch(pos_batch_df, batch_id: int):
    log_batch_info("POSITIONS", pos_batch_df, batch_id)
    spark = pos_batch_df.sparkSession
    now = datetime.now()

    incoming = pos_batch_df.withColumn("_first_seen", F.lit(now).cast("timestamp"))
    pending = _read_pending(spark, batch_id)
    combined = incoming if pending is None else incoming.unionByName(pending)

    with _wx_lock:
        wx_copy = _wx_buffer_pdf.copy()
    weather_snapshot_df = (
        spark.createDataFrame([], schema=WX_SNAPSHOT_SCHEMA) if wx_copy.empty
        else spark.createDataFrame(wx_copy, schema=WX_SNAPSHOT_SCHEMA)
    )
    wx = prepare_weather(weather_snapshot_df).persist(StorageLevel.MEMORY_AND_DISK)

    core = attach_stations(combined.dropDuplicates(["MMSI", "time_utc"]), _stations_df, MAX_STATION_KM)
    core = mark_waiting_for_weather(core, wx)
    core = core.withColumn(
        "_hold", F.col("_wx_wait") & (F.col("_first_seen") > F.lit(now - MAX_WEATHER_WAIT).cast("timestamp"))
    ).localCheckpoint(eager=True)

    ready = core.filter(~F.col("_hold")).drop("_hold", "_wx_wait", "_first_seen")

    av_pdf, sad_pdf = _alert_resolver.snapshot()
    av_df = (
        spark.createDataFrame([], schema=ALERT_VERSIONS_SCHEMA)
        if av_pdf.empty
        else spark.createDataFrame(av_pdf, schema=ALERT_VERSIONS_SCHEMA)
    )
    sad_df = (
        spark.createDataFrame([], schema=STATION_ALERT_DIST_SCHEMA)
        if sad_pdf.empty
        else spark.createDataFrame(sad_pdf, schema=STATION_ALERT_DIST_SCHEMA)
    )

    df_enriched = (enrich_core(ready, wx, alert_versions_df=av_df, station_alert_dist_df=sad_df)
                   .persist(StorageLevel.MEMORY_AND_DISK))

    (df_enriched.write.mode("append").partitionBy("dt")
        .option("compression", "snappy")
        .parquet(SINK_PATH))

    df_features = compute_rolling_features(df_enriched)
    df_predictions = run_model_inference(df_features)

    write_to_hbase(df_predictions)

    _write_pending(spark, batch_id, core.filter(F.col("_hold")).select(*[f.name for f in PENDING_SCHEMA.fields]))
    df_enriched.unpersist()
    wx.unpersist()

    logger.info("[POSITIONS][%s] written to %s and HBase, waiting for weather: %s",
                batch_id, SINK_PATH, core.filter(F.col("_hold")).count())


def wait_for_first_batch(queries, timeout_s):
    """Lets the weather and alert buffers load before positions are processed (start-up race)."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if all(q.lastProgress is not None or not q.isActive for q in queries):
            return
        time.sleep(2)
    logger.warning("buffers not loaded after %ss - starting positions anyway", timeout_s)


def main():
    global _alert_resolver, _stations_df
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    _stations_df = (
        spark.read.option("multiline", "true").json(STATIONS_PATH)
        .select(F.explode("stations").alias("s"))
        .select(
            F.col("s.id").cast("string").alias("station_id"),
            F.round(F.col("s.latitude").cast("double"), 6).alias("s_lat"),
            F.round(F.col("s.longitude").cast("double"), 6).alias("s_lon"),
        )
        .filter(F.col("station_id").isNotNull())
        .dropDuplicates(["station_id"])
    ).cache()

    _alert_resolver = AlertSpatialResolver(_stations_df.toPandas(), NUTS_PATH)

    ensure_table() 

    raw_positions = read_kafka_topic(spark, "ais_vessel_positions", AIS_POSITION_SCHEMA)
    raw_static = read_kafka_topic(spark, "ais_vessel_static", AIS_STATIC_SCHEMA)
    raw_weather = read_kafka_topic(spark, "marine_weather", MARINE_WEATHER_SCHEMA)
    raw_alerts = read_kafka_topic(spark, "meteoalarm_hazards", METEOALARM_SCHEMA)

    clean_positions = curate_positions(raw_positions)
    clean_static = curate_static(raw_static)
    clean_weather = curate_weather(raw_weather)
    clean_alerts = curate_alerts(raw_alerts)

    wx_query = (
        clean_weather.writeStream
        .foreachBatch(update_weather_buffer)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/weather")
        .trigger(processingTime="10 seconds")
        .start()
    )

    alerts_query = (
        clean_alerts.writeStream
        .foreachBatch(update_alerts_buffer)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/alerts")
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("Max JVM memory (MB):", spark.sparkContext._jvm.Runtime.getRuntime().maxMemory() / 1024 / 1024)

    wait_for_first_batch([wx_query, alerts_query], WARMUP_TIMEOUT_S)

    pos_static_stream = build_positions_with_static_stream(clean_positions, clean_static)

    pos_query = (
        pos_static_stream.writeStream
        .foreachBatch(process_positions_batch)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/positions")
        .trigger(processingTime="10 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()