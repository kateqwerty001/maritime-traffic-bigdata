import argparse
from datetime import datetime, timedelta, timezone
from common.config import *

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, StringType, StructField, StructType,  # ArrayType (NASA only)
)
from pyspark.sql.utils import AnalysisException

HDFS = "hdfs://namenode:9000"
RAW = f"{HDFS}/datalake/raw"
CUR = f"{HDFS}/datalake/curated"

LINEAGE = ["kafka_partition", "kafka_offset", "kafka_ts", "ingest_ts"]


# ---------- helpers ----------
def clean_str(name, ais_text=False):
    """Trim spaces/tabs/newlines/NUL on both ends. Empty or '@'-only (AIS padding) -> NULL.
    ais_text=True additionally strips trailing '@' padding (AIS 6-bit text, e.g. 'NAME@@@@')."""
    t = F.regexp_replace(F.col(name).cast("string"), r"^[\s\x00]+|[\s\x00]+$", "")
    if ais_text:
        t = F.regexp_replace(t, r"[@\s\x00]+$", "")
    return F.when(t.rlike(r"^@*$"), F.lit(None).cast("string")).otherwise(t)


def clean_mmsi(name):
    """MMSI as 9-char string. JSON numbers lose leading zeros -> restore (never truncate)."""
    t = clean_str(name)
    return F.when(F.length(t) < 9, F.lpad(t, 9, "0")).otherwise(t)


def ais_time(name):
    """'2026-11-19 00:49:56.809321033 +0000 UTC' -> timestamp (UTC, microseconds)."""
    m = F.regexp_extract(
        F.col(name), r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})(\.\d{1,6})?", 0)
    return F.to_timestamp(F.when(m == "", F.lit(None).cast("string")).otherwise(m))


def null_if(col, cond):
    return F.when(cond, F.lit(None)).otherwise(col)


def in_range(col, lo, hi):
    """Out-of-range values (incl. AIS 'not available' 181 / 91) -> NULL."""
    return null_if(col, (col < lo) | (col > hi))


# ---------- curated tables ----------
def _positions_base(df):
    return df.select(
        clean_mmsi("MMSI").alias("MMSI"),
        clean_str("ShipName", ais_text=True).alias("ShipName"),
        ais_time("time_utc").alias("time_utc"),
        F.col("MessageID"), F.col("RepeatIndicator"), F.col("NavigationalStatus"),
        null_if(F.col("RateOfTurn"), F.col("RateOfTurn") == -128).alias("RateOfTurn"),
        null_if(F.col("Sog"), F.abs(F.col("Sog") - 102.3) < 0.01).alias("Sog"),         # 102.3 = n/a
        F.col("PositionAccuracy"),
        F.round(in_range(F.col("Longitude"), -180, 180), 6).alias("Longitude"),          # 181 = n/a
        F.round(in_range(F.col("Latitude"), -90, 90), 6).alias("Latitude"),              # 91 = n/a
        null_if(F.col("Cog"), F.col("Cog") >= 360).alias("Cog"),                         # 360 = n/a
        null_if(F.col("TrueHeading"), F.col("TrueHeading") == 511).alias("TrueHeading"), # 511 = n/a
        null_if(F.col("Timestamp"), F.col("Timestamp") == 60).alias("Timestamp"),        # 60 = n/a
        F.col("SpecialManoeuvreIndicator"),
        *LINEAGE, "dt",
    )


def _static_base(df):
    a, b, c, d = (F.col(x) for x in ("DimensionA", "DimensionB", "DimensionC", "DimensionD"))
    length = F.when(a.isNull() | b.isNull() | ((a + b) == 0), F.lit(None)).otherwise(a + b)
    width = F.when(c.isNull() | d.isNull() | ((c + d) == 0), F.lit(None)).otherwise(c + d)
    return df.select(
        clean_mmsi("MMSI").alias("MMSI"),
        clean_str("ShipName", ais_text=True).alias("ShipName"),
        ais_time("time_utc").alias("time_utc"),
        null_if(F.col("ImoNumber"), F.col("ImoNumber") == 0).alias("ImoNumber"),
        clean_str("CallSign", ais_text=True).alias("CallSign"),
        F.col("Type"),
        clean_str("Destination", ais_text=True).alias("Destination"),
        null_if(F.col("MaximumStaticDraught"), F.col("MaximumStaticDraught") == 0).alias("MaximumStaticDraught"),
        a.alias("DimensionA"), b.alias("DimensionB"), c.alias("DimensionC"), d.alias("DimensionD"),
        length.alias("Length"),
        width.alias("Width"),
        null_if(F.col("EtaDay"), F.col("EtaDay") == 0).alias("EtaDay"),
        null_if(F.col("EtaMonth"), F.col("EtaMonth") == 0).alias("EtaMonth"),
        null_if(F.col("EtaHour"), F.col("EtaHour") == 24).alias("EtaHour"),
        null_if(F.col("EtaMinute"), F.col("EtaMinute") == 60).alias("EtaMinute"),
        *LINEAGE, "dt",
    )


def curate_weather(df):
    return df.select(
        clean_str("station_id").alias("station_id"),
        F.to_timestamp(F.col("timestamp")).alias("timestamp"),
        F.round(F.col("latitude"), 6).alias("latitude"),
        F.round(F.col("longitude"), 6).alias("longitude"),
        F.round(F.col("wave_height"), 4).alias("wave_height"),
        "wave_direction",
        F.round(F.col("wave_period"), 4).alias("wave_period"),
        F.round(F.col("ocean_current_velocity"), 4).alias("ocean_current_velocity"),
        F.round(F.col("ocean_current_direction"), 4).alias("ocean_current_direction"),
        "sea_surface_temperature",
        F.round(F.col("sea_level_height_msl"), 4).alias("sea_level_height_msl"),
        *LINEAGE, "dt",
    )


# EVENT_SCHEMA = StructType([
#     StructField("id", StringType()),
#     StructField("title", StringType()),
#     StructField("description", StringType()),
#     StructField("link", StringType()),
#     StructField("closed", StringType()),
#     StructField("categories", ArrayType(StructType([
#         StructField("id", StringType()), StructField("title", StringType())]))),
#     StructField("sources", ArrayType(StructType([
#         StructField("id", StringType()), StructField("url", StringType())]))),
#     StructField("geometry", ArrayType(StructType([
#         StructField("magnitudeValue", DoubleType()),
#         StructField("magnitudeUnit", StringType()),
#         StructField("date", StringType()),
#         StructField("type", StringType()),
#         StructField("coordinates", StringType()),   # Point -> [lon,lat]; Polygon -> nested; kept as JSON text
#     ]))),
# ])


# def parse_events(df):
#     return df.withColumn("e", F.from_json(F.col("value_json"), EVENT_SCHEMA))


# def curate_hazards_events(df):
#     p = parse_events(df)
#     return p.select(
#         F.col("event_id"),
#         clean_str("e.title").alias("title"),
#         F.col("e.description").alias("description"),
#         F.col("e.link").alias("link"),
#         F.to_timestamp(F.col("e.closed")).alias("closed"),                 # NULL = active
#         F.col("e.categories")[0]["id"].alias("category_id"),
#         F.col("e.categories")[0]["title"].alias("category_title"),
#         F.col("e.sources")[0]["id"].alias("source_id"),
#         F.col("e.sources")[0]["url"].alias("source_url"),
#         F.size("e.geometry").alias("geometry_count"),
#         F.col("e.closed").isNull().alias("is_active"),
#         marine_relevant(F.col("e.categories")).alias("is_marine_relevant"),
#         *LINEAGE, "dt",
#     )


# def curate_hazards_geometry(df):
#     p = parse_events(df).select(
#         "event_id", F.col("e.closed").isNull().alias("is_active"),
#         F.col("e.categories")[0]["id"].alias("category_id"),
#         marine_relevant(F.col("e.categories")).alias("is_marine_relevant"),
#         "e.geometry", *LINEAGE, "dt")
#     x = p.select("event_id", "is_active", "category_id", "is_marine_relevant",
#                  F.posexplode("geometry").alias("obs_index", "g"), *LINEAGE, "dt")
#     is_point = F.col("g.type") == "Point"
#     return x.select(
#         "event_id", "obs_index", "category_id", "is_active", "is_marine_relevant",
#         F.to_timestamp(F.col("g.date")).alias("obs_time"),
#         F.col("g.type").alias("geom_type"),
#         F.round(F.when(is_point, F.get_json_object("g.coordinates", "$[0]").cast("double")), 6).alias("lon"),
#         F.round(F.when(is_point, F.get_json_object("g.coordinates", "$[1]").cast("double")), 6).alias("lat"),
#         F.col("g.coordinates").alias("coordinates_json"),
#         F.col("g.magnitudeValue").alias("magnitude_value"),
#         F.col("g.magnitudeUnit").alias("magnitude_unit"),
#         *LINEAGE, "dt",
#     )

def curate_meteoalarm(df):
    event_lower = F.lower(F.col("cap_event"))
    return df.select(
        clean_str("alert_id").alias("alert_id"),
        F.to_timestamp(F.col("alert_updated")).alias("alert_updated"),
        clean_str("cap_link").alias("cap_link"),
        clean_str("cap_status").alias("cap_status"),
        clean_str("cap_msg_type").alias("cap_msg_type"),
        clean_str("cap_event").alias("cap_event"),
        clean_str("cap_severity").alias("cap_severity"),
        F.to_timestamp(F.col("cap_onset")).alias("cap_onset"),
        F.to_timestamp(F.col("cap_expires")).alias("cap_expires"),
        clean_str("cap_area_desc").alias("cap_area_desc"),
        clean_str("cap_geocode").alias("cap_geocode"),
        clean_str("cap_polygon").alias("cap_polygon"),
        F.regexp_extract(F.col("cap_link"), r"feeds-([^/]+)/", 1).alias("country_feed"),
        (clean_str("cap_polygon").isNotNull()).alias("has_polygon"),
        event_lower.rlike(r"wind|coastal|flood|rain|storm|fog|wave|gale").alias("is_marine_relevant"),
        *LINEAGE, "dt",
    )

# ---------- business enrichment  ----------
# MARINE_CATEGORIES = ["severeStorms", "seaLakeIce", "earthquakes", "volcanoes", "floods"]


# def marine_relevant(categories):
#     """True if ANY of the event's categories is relevant for navigation."""
#     return F.coalesce(F.exists(categories, lambda c: c["id"].isin(MARINE_CATEGORIES)), F.lit(False))


def is_vessel(mmsi):
    """Ship MMSI = 9 digits, first digit 2-7 (MID 200-799). Others: aids to navigation (99x),
    SAR aircraft (111x), coast stations (00x), AIS-SART (970-974) ... -> False."""
    return F.coalesce(mmsi.rlike(r"^[2-7]\d{8}$"), F.lit(False))


def vessel_category(t):
    """AIS ship-type code -> readable category (ITU-R M.1371 table). 0/NULL = not available."""
    return (
        F.when(t.isNull() | (t == 0), F.lit(None).cast("string"))
        .when(t.between(20, 29), "wing_in_ground")
        .when(t == 30, "fishing")
        .when(t.isin(31, 32), "towing")
        .when(t == 33, "dredging")
        .when(t == 34, "diving")
        .when(t == 35, "military")
        .when(t == 36, "sailing")
        .when(t == 37, "pleasure")
        .when(t.between(40, 49), "high_speed")
        .when(t == 50, "pilot")
        .when(t == 51, "search_rescue")
        .when(t == 52, "tug")
        .when(t == 53, "port_tender")
        .when(t == 54, "anti_pollution")
        .when(t == 55, "law_enforcement")
        .when(t.isin(56, 57, 58, 59), "other_special")
        .when(t.between(60, 69), "passenger")
        .when(t.between(70, 79), "cargo")
        .when(t.between(80, 89), "tanker")
        .otherwise("other")
    )


def curate_positions(df):
    p = _positions_base(df)
    return (
        p.withColumn("is_vessel", is_vessel(F.col("MMSI")))
        .withColumn("has_position", F.col("Longitude").isNotNull() & F.col("Latitude").isNotNull()
                    & ~((F.col("Longitude") == 0) & (F.col("Latitude") == 0)))
        .withColumn("is_moving", F.col("Sog") > MOVING_KN)
    )


def curate_static(df):
    s = _static_base(df)
    return (
        s.withColumn("vessel_category", vessel_category(F.col("Type")))
        .withColumn("is_vessel", is_vessel(F.col("MMSI")))
    )


# ---------- streaming: RAW (parquet, append-only) -> CURATED ----------
# (raw topic, curated table, function)
STREAMS = [
    ("ais_vessel_positions", "positions", curate_positions),
    ("ais_vessel_static", "static", curate_static),
    ("marine_weather", "weather", curate_weather),
    # ("nasa_hazards", "hazards_events", curate_hazards_events),
    # ("nasa_hazards", "hazards_geometry", curate_hazards_geometry),
    ("meteoalarm_hazards", "meteoalarm_events", curate_meteoalarm),
]
TABLES = [s[1] for s in STREAMS]
CKPT = f"{HDFS}/checkpoints/curate"


def start_stream(spark, topic, table, fn, trigger, max_files):
    path = f"{RAW}/{topic}"
    try:
        schema = spark.read.parquet(path).schema
    except AnalysisException as e:
        print(f"[skip] {table}: no raw data yet ({str(e)[:80]})", flush=True)
        return None
    src = (
        spark.readStream.schema(schema)
        .option("maxFilesPerTrigger", max_files)
        .parquet(path)
    )
    q = (
        fn(src).writeStream.format("parquet").outputMode("append")
        .partitionBy("dt")
        .option("compression", "snappy")
        .option("path", f"{CUR}/{table}")
        .option("checkpointLocation", f"{CKPT}/{table}")  # remembers which raw files are done
        .queryName(f"curate_{table}")
        .trigger(processingTime=trigger)
        .start()
    )
    print(f"[started] {table}", flush=True)
    return q


def main():
    ap = argparse.ArgumentParser(description="RAW -> CURATED streaming (exactly-once via checkpoint)")
    ap.add_argument("--trigger", default="5 minutes", help="micro-batch interval (default: 5 minutes)")
    ap.add_argument("--max-files", type=int, default=200, help="max raw files per micro-batch")
    ap.add_argument("--tables", nargs="+", default=TABLES, choices=TABLES)
    args = ap.parse_args()

    spark = (
        SparkSession.builder.appName("curate")
        .config("spark.hadoop.fs.defaultFS", HDFS)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    started = [
        start_stream(spark, topic, table, fn, args.trigger, args.max_files)
        for topic, table, fn in STREAMS if table in args.tables
    ]
    if not any(started):
        raise SystemExit("no raw data yet - start curate after raw_ingest has written something")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()