import argparse
import threading
from datetime import datetime, timedelta, timezone

import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType
import time
import logging
import os
from uuid import uuid4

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

from streaming.hbase_sink import ensure_table, write_predictions, write_to_hbase

from common.config import ENR, CUR, HDFS, MAX_STATION_KM
from streaming.ml_inference import StreamingML, validate_id
from streaming.ml_io import filesystem, numeric_dirs, publish
from streaming.production_io import publish_table, register_table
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
_ml = None
_ml_enabled = False
_skip_hbase = False
_position_offsets = "earliest"
_isolated_ml = False
_production_ml = False
_commit_root = None
_run_id = None
_weather_offsets = "earliest"
_position_limit = None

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
        # --driver-memory from spark-submit controls the JVM; do not override it.
        .config("spark.hadoop.dfs.replication", "1")
        .config("spark.sql.shuffle.partitions", "4" if (_isolated_ml or _production_ml) else "8")
        .getOrCreate()
    )


def read_kafka_topic(spark: SparkSession, topic: str, schema, starting_offsets="earliest",
                     max_offsets=None):
    """Kafka -> parsed records + lineage. Limit each input in isolated ML tests."""
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
              .option("subscribe", topic)
              .option("startingOffsets", starting_offsets)
              .option("failOnDataLoss", "true" if _production_ml else "false")
              .option("minPartitions", 1))
    if max_offsets is not None:
        reader = reader.option("maxOffsetsPerTrigger", int(max_offsets))
    return (
        reader.load()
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
    if (_isolated_ml or _production_ml) and (batch_id == 0 or batch_id % 10 == 0):
        print(f"[weather][{batch_id}] new_rows={len(new_pdf)} buffer_rows={len(_wx_buffer_pdf)}",
              flush=True)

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
    if _isolated_ml or _production_ml:
        print(f"[alerts][{batch_id}] new_rows={len(new_alerts_pdf)}", flush=True)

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


def _isolated_batch_path(batch_id):
    return f"{_commit_root or SINK_PATH}/batches/{batch_id}"


def _isolated_previous_pending(spark, batch_id):
    root = _commit_root or SINK_PATH
    P, fs = filesystem(spark, root)
    ids = [i for i in numeric_dirs(fs, P, root + "/batches") if i < batch_id]
    return (spark.read.schema(PENDING_SCHEMA).parquet(
                _isolated_batch_path(ids[-1]) + "/pending") if ids else None)


def _commit_isolated(spark, batch_id, enriched, waiting):
    root = _commit_root or SINK_PATH
    P, fs = filesystem(spark, root)
    fs.mkdirs(P(root + "/batches"))
    dest = _isolated_batch_path(batch_id)
    staging = f"{root}/_staging_{uuid4().hex}"
    committed = False
    try:
        fs.mkdirs(P(staging))
        print(f"[positions][{batch_id}] save enriched positions", flush=True)
        enriched.coalesce(2).write.mode("errorifexists").parquet(staging + "/positions")
        if _production_ml:
            (enriched.coalesce(2).write.mode("errorifexists")
             .partitionBy("dt").parquet(staging + "/table_positions"))
        waiting.select(*[f.name for f in PENDING_SCHEMA.fields]).coalesce(1).write.mode(
            "errorifexists").parquet(staging + "/pending")
        publish(fs, P, staging, dest)
        committed = True
    finally:
        if not committed:
            fs.delete(P(staging), True)


def _read_committed_positions(spark, path):
    return spark.read.parquet(path + "/positions")


def _publish_enriched(spark, path, batch_id):
    P, fs = filesystem(spark, path)
    marker = P(path + "/_TABLE_PUBLISHED")
    if fs.exists(marker):
        return
    count = publish_table(spark, path + "/table_positions", SINK_PATH,
                          f"ml-{_run_id}-{int(batch_id):012d}")
    fs.create(marker, False).close()
    fs.delete(P(path + "/table_positions"), True)
    print(f"[positions][{batch_id}] published {count} files to {SINK_PATH}", flush=True)


def restore_context(spark):
    P, fs = filesystem(spark, CUR)
    def has_parquet(path):
        if not fs.exists(P(path)):
            return False
        it = fs.listFiles(P(path), True)
        while it.hasNext():
            if it.next().getPath().getName().endswith(".parquet"):
                return True
        return False

    if has_parquet(CUR + "/weather"):
        recent = (spark.read.parquet(CUR + "/weather")
                  .filter(F.col("timestamp").between(
                      F.current_timestamp() - F.expr("INTERVAL 2 HOURS"),
                      F.current_timestamp() + F.expr("INTERVAL 1 HOUR")))
                  .withColumn("minute", F.date_trunc("minute", "timestamp")))
        from pyspark.sql import Window
        w = Window.partitionBy("station_id", "minute").orderBy(
            F.col("kafka_ts").desc_nulls_last(), F.col("kafka_offset").desc_nulls_last())
        recent = recent.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
        update_weather_buffer(recent, -1)
    if has_parquet(CUR + "/meteoalarm_events"):
        alerts = spark.read.parquet(CUR + "/meteoalarm_events")
        update_alerts_buffer(alerts.filter(F.col("alert_updated").isNotNull()), -1)
    print("[stream] archived weather/alert context restored", flush=True)


def process_positions_batch(pos_batch_df, batch_id: int):
    log_batch_info("POSITIONS", pos_batch_df, batch_id)
    spark = pos_batch_df.sparkSession
    now = datetime.now(timezone.utc)
    print(f"[positions][{batch_id}] begin", flush=True)

    if _isolated_ml or _production_ml:
        P, fs = filesystem(spark, _commit_root or SINK_PATH)
        path = _isolated_batch_path(batch_id)
        if fs.exists(P(path)):
            pos_batch_df.count()
            print(f"[positions][{batch_id}] reuse committed enrichment", flush=True)
            saved = _read_committed_positions(spark, path)
            waiting = spark.read.schema(PENDING_SCHEMA).parquet(path + "/pending")
            if _production_ml:
                _publish_enriched(spark, path, batch_id)
            predictions = _ml.process(saved, waiting, batch_id)
            if not _skip_hbase:
                write_to_hbase(run_model_inference(compute_rolling_features(saved)))
                if predictions is not None:
                    write_predictions(predictions)
            return

    incoming = pos_batch_df.withColumn("_first_seen", F.lit(now).cast("timestamp"))
    pending = (_isolated_previous_pending(spark, batch_id) if (_isolated_ml or _production_ml)
               else _read_pending(spark, batch_id))
    combined = incoming if pending is None else incoming.unionByName(pending)

    with _wx_lock:
        wx_copy = _wx_buffer_pdf.copy()
    weather_snapshot_df = (
        spark.createDataFrame([], schema=WX_SNAPSHOT_SCHEMA) if wx_copy.empty
        else spark.createDataFrame(wx_copy, schema=WX_SNAPSHOT_SCHEMA)
    )
    wx = prepare_weather(weather_snapshot_df).persist(StorageLevel.MEMORY_AND_DISK)

    print(f"[positions][{batch_id}] attach stations and weather", flush=True)
    if _isolated_ml or _production_ml:
        combined = combined.localCheckpoint(eager=True)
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

    try:
        waiting = core.filter(F.col("_hold"))
        if _isolated_ml or _production_ml:
            _commit_isolated(spark, batch_id, df_enriched, waiting)
            if _production_ml:
                _publish_enriched(spark, _isolated_batch_path(batch_id), batch_id)
        else:
            (df_enriched.write.mode("append").partitionBy("dt")
                .option("compression", "snappy")
                .parquet(SINK_PATH))
        predictions = None
        if _ml is not None:
            predictions = _ml.process(df_enriched, waiting, batch_id)

        if not _skip_hbase:
            df_features = compute_rolling_features(df_enriched)
            df_predictions = run_model_inference(df_features)
            write_to_hbase(df_predictions)
            if predictions is not None:
                write_predictions(predictions)

        if not (_isolated_ml or _production_ml):
            _write_pending(spark, batch_id, waiting.select(*[f.name for f in PENDING_SCHEMA.fields]))
        logger.info("[POSITIONS][%s] written to %s (HBase=%s), waiting for weather: %s",
                    batch_id, SINK_PATH, not _skip_hbase, waiting.count())
    finally:
        df_enriched.unpersist()
        wx.unpersist()
        core.unpersist()
        if _isolated_ml or _production_ml:
            combined.unpersist()


def wait_for_first_batch(queries, timeout_s):
    """Lets the weather and alert buffers load before positions are processed (start-up race)."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        for q in queries:
            if not q.isActive:
                raise RuntimeError(f"Enrichment query stopped during warmup: {q.exception()}")
        if all(q.lastProgress is not None for q in queries):
            return
        time.sleep(2)
    logger.warning("buffers not loaded after %ss - starting positions anyway", timeout_s)


def main():
    global _alert_resolver, _stations_df, _ml, _skip_hbase, _position_offsets
    global CHECKPOINT_DIR, PENDING_DIR, SINK_PATH, MAX_WEATHER_WAIT
    global _ml_enabled, _isolated_ml, _weather_offsets, _position_limit
    global _production_ml, _commit_root, _run_id

    parser = argparse.ArgumentParser(description="Maritime streaming enrichment + optional ML")
    parser.add_argument("--ml-run-id", help="Enable ML with a persistent, unique run ID")
    parser.add_argument("--ml-model-version", default="v001")
    parser.add_argument("--ml-allow-retrospective", action="store_true")
    parser.add_argument("--ml-lateness-seconds", type=int, default=120)
    parser.add_argument("--ml-weather-wait-seconds", type=int, default=90,
                        help="Maximum wait for enrichment in an isolated ML run")
    parser.add_argument("--ml-max-position-offsets", type=int, default=5000)
    parser.add_argument("--production", action="store_true", help="Canonical HDFS speed sink, persistent checkpoint")
    parser.add_argument("--stop-file", help="Local supervisor shutdown marker")
    parser.add_argument("--ml-test-run", action="store_true",
                        help="Independent checkpoint and enriched sink; start AIS at latest offsets; no HBase")
    parser.add_argument("--skip-hbase", action="store_true",
                        help="Skip only HBase writes and initialization")
    args = parser.parse_args()
    if args.ml_test_run and not args.ml_run_id:
        parser.error("--ml-test-run requires --ml-run-id")
    if args.production and (not args.ml_run_id or args.ml_test_run):
        parser.error("--production requires --ml-run-id and is incompatible with --ml-test-run")
    _production_ml = args.production
    _run_id = args.ml_run_id
    _skip_hbase = args.skip_hbase or args.ml_test_run
    _ml_enabled = bool(args.ml_run_id)
    _isolated_ml = args.ml_test_run
    if args.ml_weather_wait_seconds < 0 or args.ml_max_position_offsets < 1:
        parser.error("Invalid ML weather wait / offset limit")
    if args.ml_run_id:
        validate_id(args.ml_run_id)
    if args.ml_test_run:
        CHECKPOINT_DIR = f"{HDFS}/checkpoints/ais_streaming_ml_tests/{args.ml_run_id}"
        PENDING_DIR = f"{CHECKPOINT_DIR}/_pending_positions"
        SINK_PATH = f"{ENR}/ais_positions_stream_tests/{args.ml_run_id}"
        _position_offsets = "latest"
        _weather_offsets = "latest"
        _position_limit = args.ml_max_position_offsets
        MAX_WEATHER_WAIT = timedelta(seconds=args.ml_weather_wait_seconds)
    if _production_ml:
        CHECKPOINT_DIR = f"{HDFS}/checkpoints/ais_streaming_ml_main/{args.ml_run_id}"
        PENDING_DIR = f"{CHECKPOINT_DIR}/_pending_positions"
        _commit_root = f"{SINK_PATH}/_ml_commits/{args.ml_run_id}"
        _position_offsets = "latest"
        _weather_offsets = "latest"
        _position_limit = args.ml_max_position_offsets
        MAX_WEATHER_WAIT = timedelta(seconds=args.ml_weather_wait_seconds)
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    if _production_ml:
        register_table(spark, SINK_PATH)
    if args.ml_run_id:
        _ml = StreamingML(spark, args.ml_run_id, args.ml_model_version,
                          f"{CHECKPOINT_DIR}/positions", args.ml_lateness_seconds,
                          args.ml_allow_retrospective,
                          runtime_config=dict(
                              **({"production": True, "commit_root": _commit_root} if _production_ml else {}),
                              isolated=_isolated_ml, enriched_sink=SINK_PATH,
                              weather_wait_seconds=int(MAX_WEATHER_WAIT.total_seconds()),
                              position_limit=_position_limit, weather_offsets=_weather_offsets,
                              position_offsets=_position_offsets))
        print(f"[ml] checkpoint={CHECKPOINT_DIR} enriched={SINK_PATH} HBase={not _skip_hbase}",
              flush=True)
        if _isolated_ml:
            print("[ml] isolated: fresh positions/weather, static+alert history; "
                  "missing context is represented by existing feature flags", flush=True)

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

    if _production_ml:
        restore_context(spark)
    if not _skip_hbase:
        ensure_table()

    raw_positions = read_kafka_topic(spark, "ais_vessel_positions", AIS_POSITION_SCHEMA,
                                    _position_offsets, _position_limit)
    raw_static = read_kafka_topic(spark, "ais_vessel_static", AIS_STATIC_SCHEMA,
                                  max_offsets=15000 if (_isolated_ml or _production_ml) else None)
    raw_weather = read_kafka_topic(spark, "marine_weather", MARINE_WEATHER_SCHEMA,
                                   _weather_offsets, 10000 if (_isolated_ml or _production_ml) else None)
    raw_alerts = read_kafka_topic(spark, "meteoalarm_hazards", METEOALARM_SCHEMA,
                                 max_offsets=5000 if (_isolated_ml or _production_ml) else None)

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

    print("[stream] warming up weather and alert queries", flush=True)
    wait_for_first_batch([wx_query, alerts_query], 90 if (_isolated_ml or _production_ml) else WARMUP_TIMEOUT_S)
    print("[stream] starting positions query; new-run offset policy:", _position_offsets, flush=True)

    pos_static_stream = build_positions_with_static_stream(clean_positions, clean_static)

    pos_query = (
        pos_static_stream.writeStream
        .foreachBatch(process_positions_batch)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/positions")
        .trigger(processingTime="1 minute" if _ml is not None else "10 seconds")
        .start()
    )

    try:
        if not args.stop_file:
            spark.streams.awaitAnyTermination()
        else:
            while not os.path.exists(args.stop_file):
                if spark.streams.awaitAnyTermination(2):
                    raise RuntimeError("A streaming query stopped unexpectedly")
            print("[stream] maintenance requested; stopping queries", flush=True)
    finally:
        for q in spark.streams.active:
            q.stop()
        spark.stop()


if __name__ == "__main__":
    main()