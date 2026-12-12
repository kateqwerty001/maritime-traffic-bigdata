import argparse

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window as W
from pyspark.sql import functions as F
try:
    from pyspark.errors import AnalysisException
except ImportError:                      # older PySpark
    from pyspark.sql.utils import AnalysisException

from common.config import (CUR, ENR, HDFS, MAX_STATION_KM, NUTS_PATH, RISK_HORIZONS_MIN,
                           SHUFFLE_PARTITIONS, UPCOMING_HOURS, WX_COLS)
from common.geo import attach_nearest_station, station_alert_distances
from common.risk import add_projection, add_risk_all


# ---------------------------------------------------------------- helpers
def read_or_none(spark, table):
    try:
        return spark.read.parquet(f"{CUR}/{table}")
    except AnalysisException:
        print(f"[skip] curated/{table} does not exist")
        return None


# ---------------------------------------------------------------- positions
def build_positions(spark, d_from, d_to):
    pos = (spark.read.parquet(f"{CUR}/positions")
           .filter(F.col("MMSI").isNotNull() & F.col("time_utc").isNotNull())
           .withColumnRenamed("dt", "ingest_dt")
           .withColumn("dt", F.to_date("time_utc")))
    if d_from:
        pos = pos.filter(F.col("dt") >= F.lit(d_from).cast("date"))
    if d_to:
        pos = pos.filter(F.col("dt") <= F.lit(d_to).cast("date"))
    return pos.dropDuplicates(["MMSI", "time_utc"])


# ---------------------------------------------------------------- static
def build_static_dim(spark):
    w = W.partitionBy("MMSI").orderBy(F.col("ingest_ts").desc_nulls_last())
    return (spark.read.parquet(f"{CUR}/static")
            .filter(F.col("MMSI").isNotNull())
            .withColumn("rn", F.row_number().over(w)).filter("rn = 1")
            .select("MMSI",
                    F.col("Type").alias("ship_type"),
                    "vessel_category", "Length", "Width", "MaximumStaticDraught",
                    F.lit(True).alias("has_static")))


# ---------------------------------------------------------------- stations + weather
def build_stations(spark):
    return (spark.read.parquet(f"{CUR}/weather")
            .select("station_id", "latitude", "longitude")
            .filter(F.col("station_id").isNotNull())
            .groupBy("station_id")
            .agg(F.max("latitude").alias("s_lat"), F.max("longitude").alias("s_lon")))


def build_weather(spark, d_from, d_to):
    wx = (spark.read.parquet(f"{CUR}/weather")
          .select("station_id", "timestamp", *WX_COLS)
          .filter(F.col("station_id").isNotNull() & F.col("timestamp").isNotNull())
          .withColumn("minute", F.date_trunc("minute", F.col("timestamp")))
          .drop("timestamp"))
    if d_from:
        wx = wx.filter(F.col("minute") >= F.lit(d_from).cast("timestamp"))
    if d_to:
        wx = wx.filter(F.col("minute") < F.date_add(F.lit(d_to).cast("date"), 1).cast("timestamp"))
    return (wx.dropDuplicates(["station_id", "minute"])
              .withColumnRenamed("station_id", "st_ok")
              .withColumn("has_weather", F.lit(True)))


# ---------------------------------------------------------------- look-ahead (risk)
def add_lookahead_stations(core, stations, max_km, horizons):
    """For every horizon: projected position (dead reckoning) -> key of its nearest station, h{H}_st_ok.
    All h{H}_* columns are temporary; add_risk_all drops them."""
    for h in horizons:
        core = add_projection(core, h)
        core = attach_nearest_station(core, stations, max_km, lat=f"h{h}_lat", lon=f"h{h}_lon",
                                      prefix=f"h{h}_",
                                      valid=F.col("has_position") & F.col(f"h{h}_lat").isNotNull())
    return core


def needed_weather(wx, core, horizons):
    """Keep only weather rows that some position (now or projected) will look up."""
    keys = None
    for c in ["st_ok"] + [f"h{h}_st_ok" for h in horizons]:
        k = core.select(F.col(c).alias("st_ok"), "minute").filter(F.col("st_ok").isNotNull())
        keys = k if keys is None else keys.unionByName(k)
    return wx.join(keys.distinct(), ["st_ok", "minute"], "left_semi")


def ahead_weather(wx, h):
    return wx.select(F.col("st_ok").alias(f"h{h}_st_ok"), "minute",
                     F.col("wave_height").alias(f"h{h}_wave_height"),
                     F.col("wave_period").alias(f"h{h}_wave_period"),
                     F.col("ocean_current_velocity").alias(f"h{h}_ocean_current_velocity"))


# ---------------------------------------------------------------- alerts
def build_alert_versions(spark):
    a = read_or_none(spark, "meteoalarm_events")
    if a is None:
        return None
    far = F.lit("2999-01-01 00:00:00").cast("timestamp")
    sev = F.lower(F.col("cap_severity"))
    a = (a.filter(F.col("alert_id").isNotNull() & F.col("alert_updated").isNotNull())
          .withColumn("alert_key", F.sha1(F.concat_ws("|", F.col("alert_id"),
                                                      F.col("alert_updated").cast("string"))))
          .dropDuplicates(["alert_key"])
          .withColumn("next_upd", F.lead("alert_updated").over(
              W.partitionBy("alert_id").orderBy("alert_updated"))))
    return a.select(
        "alert_key", "alert_id", "cap_event", "cap_polygon", "cap_geocode", "cap_area_desc",
        F.col("alert_updated").alias("valid_from"),
        F.coalesce("cap_onset", "alert_updated").alias("cap_onset"),
        F.when(F.lower(F.col("cap_msg_type")).rlike("cancel"), F.col("alert_updated"))
         .otherwise(F.coalesce(F.least(F.col("cap_expires"), F.col("next_upd")), far))
         .alias("valid_to"),
        F.when(sev == "extreme", 4).when(sev == "severe", 3)
         .when(sev == "moderate", 2).when(sev == "minor", 1).otherwise(0).alias("severity_rank"),
    )


def _alerts_at(core, station_col, av_t, sad, upcoming_h):
    """(MMSI, time_utc) x alert versions valid at that time, with distance from the station in `station_col`."""
    keys = core.select("MMSI", "time_utc", F.col(station_col).alias("station_id"))
    j = keys.join(
        F.broadcast(av_t),
        (F.col("time_utc") >= F.col("valid_from")) & (F.col("time_utc") < F.col("valid_to"))
        & (F.col("cap_onset").cast("long") <= F.col("time_utc").cast("long") + upcoming_h * 3600))
    return (j.join(sad, ["alert_key", "station_id"], "left") if sad is not None
            else j.withColumn("dist_km", F.lit(None).cast("double")))


def attach_alerts(spark, core, stations, nuts_path, upcoming_h, horizons=()):
    av = build_alert_versions(spark)
    agg, aggs_h = None, []
    if av is not None and av.limit(1).count() > 0:
        av.write.mode("overwrite").parquet(f"{ENR}/_dims/alert_versions")
        sad = station_alert_distances(spark, av, stations, nuts_path) if nuts_path else None
        if sad is not None:
            sad.write.mode("overwrite").parquet(f"{ENR}/_dims/station_alert_dist")

        av_t = av.select("alert_key", "cap_event", "valid_from", "cap_onset", "valid_to", "severity_rank")
        j = _alerts_at(core, "st_ok", av_t, sad, upcoming_h)
        act = F.col("cap_onset") <= F.col("time_utc")
        agg = j.groupBy("MMSI", "time_utc").agg(
            F.sum(F.when(act, 1).otherwise(0)).alias("n_active_alerts"),
            F.sum(F.when(~act, 1).otherwise(0)).alias("n_upcoming_alerts"),
            F.max(F.when(act, F.col("severity_rank"))).alias("max_active_severity"),
            F.min(F.when(act, F.col("dist_km"))).alias("dist_to_active_alert_km"),
            F.min(F.when(~act, (F.col("cap_onset").cast("long") - F.col("time_utc").cast("long")) / 3600.0))
             .alias("hours_to_onset"),
            F.concat_ws(",", F.sort_array(F.collect_set(F.when(act, F.col("cap_event")))))
             .alias("active_alert_events"))
        for h in horizons:      # look-ahead: only active alerts at the projected point (temporary columns)
            aggs_h.append(_alerts_at(core, f"h{h}_st_ok", av_t, sad, 0)
                          .groupBy("MMSI", "time_utc")
                          .agg(F.max("severity_rank").alias(f"h{h}_max_active_severity"),
                               F.min("dist_km").alias(f"h{h}_dist_to_active_alert_km")))

    if agg is not None:
        out = core.join(agg, ["MMSI", "time_utc"], "left")
        for a_h in aggs_h:
            out = out.join(a_h, ["MMSI", "time_utc"], "left")
    else:
        out = (core.withColumn("n_active_alerts", F.lit(0)).withColumn("n_upcoming_alerts", F.lit(0))
                   .withColumn("max_active_severity", F.lit(0))
                   .withColumn("dist_to_active_alert_km", F.lit(None))
                   .withColumn("hours_to_onset", F.lit(None))
                   .withColumn("active_alert_events", F.lit(None)))
        for h in horizons:
            out = (out.withColumn(f"h{h}_max_active_severity", F.lit(0))
                      .withColumn(f"h{h}_dist_to_active_alert_km", F.lit(None)))

    fill = {"n_active_alerts": 0, "n_upcoming_alerts": 0, "max_active_severity": 0}
    types = {"n_active_alerts": "int", "n_upcoming_alerts": "int", "max_active_severity": "int",
             "dist_to_active_alert_km": "double", "hours_to_onset": "double", "active_alert_events": "string"}
    for h in horizons:
        fill[f"h{h}_max_active_severity"] = 0
        types[f"h{h}_max_active_severity"] = "int"
        types[f"h{h}_dist_to_active_alert_km"] = "double"
    out = (out.fillna(fill)
              .withColumn("active_alert_events",
                          F.when(F.length("active_alert_events") > 0, F.col("active_alert_events")))
              .withColumn("has_active_alert", F.col("n_active_alerts") > 0)
              .withColumn("alert_status",
                          F.when(F.col("n_active_alerts") > 0, "active")
                           .when(F.col("n_upcoming_alerts") > 0, "upcoming")
                           .otherwise("none")))
    for c, t in types.items():
        out = out.withColumn(c, F.col(c).cast(t))
    return out


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description="CURATED -> ENRICHED")
    ap.add_argument("--nuts", default=NUTS_PATH, help="NUTS GeoJSON (GISCO), path accessible to the driver")
    ap.add_argument("--from-date", help="YYYY-MM-DD (event date UTC), inclusive")
    ap.add_argument("--to-date", help="YYYY-MM-DD (event date UTC), inclusive")
    ap.add_argument("--max-station-km", type=float, default=float(MAX_STATION_KM))
    ap.add_argument("--upcoming-hours", type=int, default=UPCOMING_HOURS)
    ap.add_argument("--shuffle-partitions", type=int, default=SHUFFLE_PARTITIONS)
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("enrich")
             .config("spark.hadoop.fs.defaultFS", HDFS)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(a.shuffle_partitions))
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    hz = RISK_HORIZONS_MIN

    pos = build_positions(spark, a.from_date, a.to_date).persist(StorageLevel.MEMORY_AND_DISK)
    stations = build_stations(spark)
    (stations.withColumnRenamed("s_lat", "latitude").withColumnRenamed("s_lon", "longitude")
             .write.mode("overwrite").parquet(f"{ENR}/_dims/stations"))

    core = attach_nearest_station(pos, stations, a.max_station_km)
    core = add_lookahead_stations(core, stations, a.max_station_km, hz)
    core = core.join(F.broadcast(build_static_dim(spark)), "MMSI", "left").persist(StorageLevel.MEMORY_AND_DISK)

    wx = needed_weather(build_weather(spark, a.from_date, a.to_date), core, hz).persist(StorageLevel.MEMORY_AND_DISK)
    core1 = core.join(wx, ["st_ok", "minute"], "left")
    for h in hz:
        core1 = core1.join(ahead_weather(wx, h), [f"h{h}_st_ok", "minute"], "left")
    core1 = core1.persist(StorageLevel.MEMORY_AND_DISK)

    out = attach_alerts(spark, core1, stations, a.nuts, a.upcoming_hours, hz)
    out = (out
           .withColumn("has_static", F.coalesce(F.col("has_static"), F.lit(False)))
           .withColumn("vessel_category", F.coalesce(F.col("vessel_category"), F.lit("unknown")))
           .withColumn("has_weather", F.coalesce(F.col("has_weather"), F.lit(False))))
    out = add_risk_all(out, hz).drop("st_ok", "minute")

    (out.repartition("dt")
        .write.mode("overwrite").partitionBy("dt")
        .option("compression", "snappy")
        .option("maxRecordsPerFile", 1_000_000)
        .parquet(f"{ENR}/ais_positions"))
    print(f"[done] {ENR}/ais_positions")

    for df_ in (core1, wx, core, pos):
        df_.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()