import argparse
import re

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window as W
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

HDFS = "hdfs://namenode:9000"
CUR = f"{HDFS}/datalake/curated"
ENR = f"{HDFS}/datalake/enriched"

METRIC_CRS = "EPSG:3035"   # ETRS89-LAEA
CELL = 100                
WX_COLS = ["wave_height", "wave_direction", "wave_period", "ocean_current_velocity",
           "ocean_current_direction", "sea_surface_temperature", "sea_level_height_msl"]

NUTS_LEGACY_MAP = {
    "FR251": "FRD11",  # Calvados
    "FR252": "FRD12",  # Manche
    "FR522": "FRH02",  # Finistère
}


# ---------------------------------------------------------------- helpers
def hav_km(lat1, lon1, lat2, lon2):
    a = (F.pow(F.sin(F.radians(lat2 - lat1) / 2), 2)
         + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2))
         * F.pow(F.sin(F.radians(lon2 - lon1) / 2), 2))
    return 2 * 6371.0088 * F.asin(F.sqrt(F.least(F.lit(1.0), a)))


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


# ---------------------------------------------------------------- station + weather
def build_stations(spark):
    return (spark.read.parquet(f"{CUR}/weather")
            .select("station_id", "latitude", "longitude")
            .filter(F.col("station_id").isNotNull())
            .groupBy("station_id")
            .agg(F.max("latitude").alias("s_lat"), F.max("longitude").alias("s_lon")))


def attach_nearest_station(pos, stations, max_km):
    p = (pos.withColumn("c_lat", F.round(F.col("Latitude") * CELL).cast("int"))
            .withColumn("c_lon", F.round(F.col("Longitude") * CELL).cast("int")))
    cells = (p.filter("has_position").select("c_lat", "c_lon").distinct()
             .withColumn("lat", F.col("c_lat") / CELL)
             .withColumn("lon", F.col("c_lon") / CELL))
    nearest = (cells.crossJoin(F.broadcast(stations))
               .withColumn("d", hav_km(F.col("lat"), F.col("lon"), F.col("s_lat"), F.col("s_lon")))
               .groupBy("c_lat", "c_lon").agg(F.min(F.struct("d", "station_id")).alias("n"))
               .select("c_lat", "c_lon", F.col("n.station_id").alias("station_id")))

    return (p.join(F.broadcast(nearest), ["c_lat", "c_lon"], "left")
             .join(F.broadcast(stations), "station_id", "left")
             .withColumn("dist_to_station_km",
                         F.round(hav_km(F.col("Latitude"), F.col("Longitude"),
                                        F.col("s_lat"), F.col("s_lon")), 3))
             .withColumn("st_ok", F.when(F.col("dist_to_station_km") <= max_km, F.col("station_id")))
             .withColumn("minute", F.date_trunc("minute", "time_utc"))
             .drop("c_lat", "c_lon", "s_lat", "s_lon"))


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


def station_alert_distances(spark, av, stations, nuts_path):
    import geopandas as gpd
    import pandas as pd
    from shapely.geometry import Polygon
    from shapely.ops import unary_union

    st = stations.toPandas()
    pts = gpd.GeoSeries(gpd.points_from_xy(st["s_lon"], st["s_lat"]),
                        crs="EPSG:4326").to_crs(METRIC_CRS)

    nuts = gpd.read_file(nuts_path)
    if nuts.crs is None:
        nuts = nuts.set_crs("EPSG:3035")
    nuts = nuts[nuts["NUTS_ID"].str.len() == 5].to_crs(METRIC_CRS)
    nuts_geom = dict(zip(nuts["NUTS_ID"], nuts.geometry))

    def parse_polygon(s):                       # "lat,lon lat,lon ..." (UK)
        try:
            ring = []
            for p in (s or "").split():
                lat, lon = map(float, p.split(","))
                ring.append((lon, lat))
            if len(ring) < 3:
                return None
            return gpd.GeoSeries([Polygon(ring).buffer(0)], crs="EPSG:4326") \
                      .to_crs(METRIC_CRS).iloc[0]
        except ValueError:
            return None

    def parse_geocode(s):
        codes = {NUTS_LEGACY_MAP.get(c, c)
                for c in re.findall(r"[A-Z]{2}[A-Z0-9]{3}", s or "")}
        geoms = [nuts_geom[c] for c in codes if c in nuts_geom]
        return unary_union(geoms) if geoms else None

    rows, unresolved = [], set()
    for r in av.select("alert_key", "cap_polygon", "cap_geocode", "cap_area_desc") \
               .toPandas().itertuples():
        g = parse_polygon(r.cap_polygon)
        if g is None:
            g = parse_geocode(r.cap_geocode)
        if g is None:
            unresolved.add(f"{r.cap_area_desc} | {r.cap_geocode}")
            continue
        rows.append(pd.DataFrame({"alert_key": r.alert_key,
                                  "station_id": st["station_id"],
                                  "dist_km": pts.distance(g).to_numpy() / 1000.0}))

    print(f"[alerts] versions with geometry: {len(rows)}, without geometry: "
        f"{len({*unresolved})} unique descriptions")
    for u in sorted(unresolved)[:10]:
        print("   without geometry:", u)
    if not rows:
        return None
    return spark.createDataFrame(pd.concat(rows, ignore_index=True))


def attach_alerts(spark, core, stations, nuts_path, upcoming_h):
    av = build_alert_versions(spark)
    agg = None
    if av is not None and av.limit(1).count() > 0:
        av.write.mode("overwrite").parquet(f"{ENR}/_dims/alert_versions")
        sad = station_alert_distances(spark, av, stations, nuts_path) if nuts_path else None
        if sad is not None:
            sad.write.mode("overwrite").parquet(f"{ENR}/_dims/station_alert_dist")

        keys = core.select("MMSI", "time_utc", F.col("st_ok").alias("station_id"))
        av_t = av.select("alert_key", "cap_event", "valid_from", "cap_onset", "valid_to", "severity_rank")
        j = keys.join(
            F.broadcast(av_t),
            (F.col("time_utc") >= F.col("valid_from")) & (F.col("time_utc") < F.col("valid_to"))
            & (F.col("cap_onset").cast("long") <= F.col("time_utc").cast("long") + upcoming_h * 3600))
        j = (j.join(sad, ["alert_key", "station_id"], "left") if sad is not None
             else j.withColumn("dist_km", F.lit(None).cast("double")))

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

    if agg is not None:
        out = core.join(agg, ["MMSI", "time_utc"], "left")
    else:   
        out = (core.withColumn("n_active_alerts", F.lit(0)).withColumn("n_upcoming_alerts", F.lit(0))
                   .withColumn("max_active_severity", F.lit(0))
                   .withColumn("dist_to_active_alert_km", F.lit(None))
                   .withColumn("hours_to_onset", F.lit(None))
                   .withColumn("active_alert_events", F.lit(None)))

    out = (out.fillna({"n_active_alerts": 0, "n_upcoming_alerts": 0, "max_active_severity": 0})
              .withColumn("active_alert_events",
                          F.when(F.length("active_alert_events") > 0, F.col("active_alert_events")))
              .withColumn("has_active_alert", F.col("n_active_alerts") > 0)
              .withColumn("alert_status",
                          F.when(F.col("n_active_alerts") > 0, "active")
                           .when(F.col("n_upcoming_alerts") > 0, "upcoming")
                           .otherwise("none")))
    for c, t in {"n_active_alerts": "int", "n_upcoming_alerts": "int", "max_active_severity": "int",
                 "dist_to_active_alert_km": "double", "hours_to_onset": "double",
                 "active_alert_events": "string"}.items():
        out = out.withColumn(c, F.col(c).cast(t))   
    return out


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description="CURATED -> ENRICHED")
    ap.add_argument("--nuts", default="/data/geo/NUTS_RG_20M_2024_3035.geojson",
                help="NUTS GeoJSON (GISCO), path accessible to the driver")
    ap.add_argument("--from-date", help="YYYY-MM-DD (event date UTC), inclusive")
    ap.add_argument("--to-date", help="YYYY-MM-DD (event date UTC), inclusive")
    ap.add_argument("--max-station-km", type=float, default=20.0)
    ap.add_argument("--upcoming-hours", type=int, default=24)
    ap.add_argument("--shuffle-partitions", type=int, default=16)
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("enrich")
             .config("spark.hadoop.fs.defaultFS", HDFS)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(a.shuffle_partitions))
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    pos = build_positions(spark, a.from_date, a.to_date).persist(StorageLevel.MEMORY_AND_DISK)
    stations = build_stations(spark)

    core = attach_nearest_station(pos, stations, a.max_station_km)
    core = core.join(F.broadcast(build_static_dim(spark)), "MMSI", "left")
    core = core.join(build_weather(spark, a.from_date, a.to_date), ["st_ok", "minute"], "left")
    core = core.persist(StorageLevel.MEMORY_AND_DISK)

    out = attach_alerts(spark, core, stations, a.nuts, a.upcoming_hours)
    out = (out
           .withColumn("has_static", F.coalesce(F.col("has_static"), F.lit(False)))
           .withColumn("vessel_category", F.coalesce(F.col("vessel_category"), F.lit("unknown")))
           .withColumn("has_weather", F.coalesce(F.col("has_weather"), F.lit(False)))
           .drop("st_ok", "minute"))

    (out.repartition("dt")
        .write.mode("overwrite").partitionBy("dt")
        .option("compression", "snappy")
        .option("maxRecordsPerFile", 1_000_000)
        .parquet(f"{ENR}/ais_positions"))
    print(f"[done] {ENR}/ais_positions")

    core.unpersist()
    pos.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()