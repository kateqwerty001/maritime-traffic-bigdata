import threading
import pandas as pd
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

cloudpickle.register_pickle_by_value(streaming)
cloudpickle.register_pickle_by_value(streaming.transformations)

from streaming.schemas import (
    AIS_POSITION_SCHEMA,
    AIS_STATIC_SCHEMA,
    MARINE_WEATHER_SCHEMA,
    METEOALARM_SCHEMA,
)
from streaming.transformations import (
    WX_COLS,
    ALERT_VERSIONS_SCHEMA,
    STATION_ALERT_DIST_SCHEMA,
    AlertSpatialResolver,
    curate_positions,
    curate_static,
    curate_weather,
    curate_alerts,
    build_positions_with_static_stream,
    enrich_batch_with_weather_and_risk,
    compute_rolling_features,
    run_model_inference,
)

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
CHECKPOINT_DIR = "hdfs://namenode:9000/checkpoints/ais_streaming_job_v2"
STATIONS_PATH = "file:///opt/spark-jobs/jobs/streaming/stations.json"
NUTS_PATH = "file:///data/geo/NUTS_RG_20M_2024_3035.geojson"

WEATHER_BUFFER_MINUTES = 60 * 2

WX_SNAPSHOT_SCHEMA = StructType([
    StructField("station_id", StringType(), True),
    StructField("minute", TimestampType(), True),
    *[StructField(c, DoubleType(), True) for c in WX_COLS],
])

_wx_lock = threading.Lock()
_wx_buffer_pdf = pd.DataFrame(columns=[f.name for f in WX_SNAPSHOT_SCHEMA.fields])
_alert_resolver: AlertSpatialResolver = None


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
            F.col("timestamp").alias("kafka_timestamp"),
            F.from_json(F.col("value").cast("string"), schema).alias("data")
        )
        .select("kafka_timestamp", "data.*")
    )

def log_batch_info(name, batch_df, batch_id):
    logger.info(
        "[%s][%s] partitions=%s columns=%s",
        name,
        batch_id,
        batch_df.rdd.getNumPartitions(),
        batch_df.columns
    )

logger = logging.getLogger("weather_debug")

def update_weather_buffer(batch_df, batch_id: int):
    log_batch_info("WEATHER", batch_df, batch_id)
    global _wx_buffer_pdf

    started = time.time()

    logger.info(
        "[WEATHER][%s] START partitions=%s",
        batch_id,
        batch_df.rdd.getNumPartitions()
    )

    new_pdf = (
        batch_df
        .select("station_id", "minute", *WX_COLS)
        .toPandas()
    )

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
    """Aktualizuje wersje alertów Meteoalarm i liczy odległości geometryczne do stacji."""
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


def process_positions_batch(pos_batch_df, batch_id: int):
    log_batch_info("POSITIONS", pos_batch_df, batch_id)
    """Przetwarza micro-batch pozycji: łączy z pogodą i alertami, liczy ryzyko, cechy i predykcję."""
    if pos_batch_df.isEmpty():
        return

    spark = pos_batch_df.sparkSession

    with _wx_lock:
        wx_copy = _wx_buffer_pdf.copy()

    if wx_copy.empty:
        weather_snapshot_df = spark.createDataFrame([], schema=WX_SNAPSHOT_SCHEMA)
    else:
        weather_snapshot_df = spark.createDataFrame(wx_copy, schema=WX_SNAPSHOT_SCHEMA)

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

    df_enriched = enrich_batch_with_weather_and_risk(
        pos_batch_df=pos_batch_df,
        weather_snapshot_df=weather_snapshot_df,
        alert_versions_df=av_df,
        station_alert_dist_df=sad_df,
    )

    df_features = compute_rolling_features(df_enriched)

    df_predictions = run_model_inference(df_features)

    df_predictions.show(20, truncate=False)


def main():
    global _alert_resolver
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    stations_static_df = (
        spark.read.option("multiline", "true").json(STATIONS_PATH)
        .select(F.explode("stations").alias("s"))
        .select(
            F.col("s.id").cast("string").alias("station_id"),
            F.round(F.col("s.latitude").cast("double"), 6).alias("station_lat"),
            F.round(F.col("s.longitude").cast("double"), 6).alias("station_lon"),
        )
        .filter(F.col("station_id").isNotNull())
        .dropDuplicates(["station_id"])
    ).cache()

    _alert_resolver = AlertSpatialResolver(stations_static_df.toPandas(), NUTS_PATH)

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

    pos_static_stream = build_positions_with_static_stream(
        spark=spark,
        pos_df=clean_positions,
        static_df=clean_static,
        stations_static_df=stations_static_df,
        max_station_km=20.0,
    )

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