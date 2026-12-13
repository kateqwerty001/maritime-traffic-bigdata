import hashlib
import re
import threading
import geopandas as gpd
import pandas as pd
from typing import Optional
from shapely.geometry import Polygon
from shapely.ops import unary_union
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, IntegerType,
    DoubleType, BooleanType, DateType
)

from common.config import (
    MAX_STATION_KM,
    CELL,
    MOVING_KN,
    WX_COLS,
    RISK_HORIZONS_MIN,
    UPCOMING_HOURS,
    METRIC_CRS,
    NUTS_LEGACY_MAP,
)
from common.geo import hav_km
from common.risk import add_projection, add_risk_all

ENRICHED_POS_SCHEMA = StructType([
    StructField("MMSI", StringType(), True),
    StructField("ShipName", StringType(), True),
    StructField("time_utc", TimestampType(), True),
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
    StructField("is_vessel", BooleanType(), True),
    StructField("has_position", BooleanType(), True),
    StructField("is_moving", BooleanType(), True),
    StructField("ingest_dt", DateType(), True),
    StructField("dt", DateType(), True),
    StructField("station_id", StringType(), True),
    StructField("dist_to_station_km", DoubleType(), True),
    StructField("st_ok", StringType(), True),
    StructField("h30_lat", DoubleType(), True),
    StructField("h30_lon", DoubleType(), True),
    StructField("h30_station_id", StringType(), True),
    StructField("h30_dist_to_station_km", DoubleType(), True),
    StructField("h30_st_ok", StringType(), True),
    StructField("h60_lat", DoubleType(), True),
    StructField("h60_lon", DoubleType(), True),
    StructField("h60_station_id", StringType(), True),
    StructField("h60_dist_to_station_km", DoubleType(), True),
    StructField("h60_st_ok", StringType(), True),
    StructField("ship_type", IntegerType(), True),
    StructField("vessel_category", StringType(), True),
    StructField("Length", IntegerType(), True),
    StructField("Width", IntegerType(), True),
    StructField("MaximumStaticDraught", DoubleType(), True),
    StructField("has_static", BooleanType(), True),
])

STATIC_STATE_SCHEMA = StructType([
    StructField("ship_type", IntegerType(), True),
    StructField("vessel_category", StringType(), True),
    StructField("Length", IntegerType(), True),
    StructField("Width", IntegerType(), True),
    StructField("MaximumStaticDraught", DoubleType(), True),
    StructField("last_ts", TimestampType(), True),
])

OUTPUT_COLS = [f.name for f in ENRICHED_POS_SCHEMA.fields]

INT_COLS = [
    "MessageID", "RepeatIndicator", "NavigationalStatus",
    "TrueHeading", "Timestamp", "SpecialManoeuvreIndicator",
    "ship_type", "Length", "Width",
]
DATE_COLS = ["ingest_dt", "dt"]


def _enrich_vessel_state(key, pdf_iter, state: GroupState):
    """Stanowe łączenie pozycji ze statykami statku po MMSI."""
    if state.exists:
        ship_type, vessel_category, length, width, draught, last_ts = state.get
    else:
        ship_type, vessel_category, length, width, draught, last_ts = (
            None, "unknown", None, None, None, pd.Timestamp.min
        )

    out_frames = []
    for pdf in pdf_iter:
        if pdf.empty:
            continue
        pdf = pdf.sort_values("event_ts")

        statics = pdf[pdf["event_type"] == "STATIC"]
        for _, row in statics.iterrows():
            ev_ts = row["event_ts"]
            if pd.notna(ev_ts) and (last_ts is pd.Timestamp.min or ev_ts >= last_ts):
                ship_type = None if pd.isna(row["ship_type"]) else int(row["ship_type"])
                vessel_category = "unknown" if pd.isna(row["vessel_category"]) else str(row["vessel_category"])
                length = None if pd.isna(row["Length"]) else int(row["Length"])
                width = None if pd.isna(row["Width"]) else int(row["Width"])
                draught = None if pd.isna(row["MaximumStaticDraught"]) else float(row["MaximumStaticDraught"])
                last_ts = ev_ts
                state.update((ship_type, vessel_category, length, width, draught, last_ts))

        positions = pdf[pdf["event_type"] == "POS"].copy()
        if not positions.empty:
            positions["ship_type"] = ship_type
            positions["vessel_category"] = vessel_category
            positions["Length"] = length
            positions["Width"] = width
            positions["MaximumStaticDraught"] = draught
            positions["has_static"] = last_ts is not pd.Timestamp.min
            out_frames.append(positions[OUTPUT_COLS])

    if out_frames:
        out_pdf = pd.concat(out_frames, ignore_index=True)

        for c in INT_COLS:
            out_pdf[c] = pd.to_numeric(out_pdf[c], errors="coerce").astype("Int32")

        for c in DATE_COLS:
            out_pdf[c] = pd.to_datetime(out_pdf[c]).dt.date

        yield out_pdf[OUTPUT_COLS]

def clean_str(name: str, ais_text: bool = False):
    t = F.regexp_replace(F.col(name).cast("string"), r"^[\s\x00]+|[\s\x00]+$", "")
    if ais_text:
        t = F.regexp_replace(t, r"[@\s\x00]+$", "")
    return F.when(t.rlike(r"^@*$"), F.lit(None).cast("string")).otherwise(t)


def clean_mmsi(name: str):
    t = clean_str(name)
    return F.when(F.length(t) < 9, F.lpad(t, 9, "0")).otherwise(t)


def ais_time(name: str):
    m = F.regexp_extract(
        F.col(name), r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})(\.\d{1,6})?", 0
    )
    return F.to_timestamp(F.when(m == "", F.lit(None).cast("string")).otherwise(m))


def null_if(col, cond):
    return F.when(cond, F.lit(None)).otherwise(col)


def in_range(col, lo, hi):
    return null_if(col, (col < lo) | (col > hi))


def is_vessel(mmsi):
    return F.coalesce(mmsi.rlike(r"^[2-7]\d{8}$"), F.lit(False))

def vessel_category(t):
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

def curate_positions(df: DataFrame) -> DataFrame:
    p = df.select(
        clean_mmsi("MMSI").alias("MMSI"),
        clean_str("ShipName", ais_text=True).alias("ShipName"),
        ais_time("time_utc").alias("time_utc"),
        F.col("MessageID"),
        F.col("RepeatIndicator"),
        F.col("NavigationalStatus"),
        null_if(F.col("RateOfTurn"), F.col("RateOfTurn") == -128).alias("RateOfTurn"),
        null_if(F.col("Sog"), F.abs(F.col("Sog") - 102.3) < 0.01).alias("Sog"),
        F.col("PositionAccuracy"),
        F.round(in_range(F.col("Longitude"), -180, 180), 6).alias("Longitude"),
        F.round(in_range(F.col("Latitude"), -90, 90), 6).alias("Latitude"),
        null_if(F.col("Cog"), F.col("Cog") >= 360).alias("Cog"),
        null_if(F.col("TrueHeading"), F.col("TrueHeading") == 511).alias("TrueHeading"),
        null_if(F.col("Timestamp"), F.col("Timestamp") == 60).alias("Timestamp"),
        F.col("SpecialManoeuvreIndicator"),
        F.to_date("kafka_timestamp").alias("ingest_dt"),
    )

    return (
        p.filter(F.col("MMSI").isNotNull() & F.col("time_utc").isNotNull())
        .withColumn("is_vessel", is_vessel(F.col("MMSI")))
        .withColumn(
            "has_position",
            F.col("Longitude").isNotNull()
            & F.col("Latitude").isNotNull()
            & ~((F.col("Longitude") == 0) & (F.col("Latitude") == 0)),
        )
        .withColumn("is_moving", F.col("Sog") > MOVING_KN)
        .withColumn("dt", F.to_date("time_utc"))
    )


def curate_static(df: DataFrame) -> DataFrame:
    a, b, c, d = (F.col(x) for x in ("DimensionA", "DimensionB", "DimensionC", "DimensionD"))
    length = F.when(a.isNull() | b.isNull() | ((a + b) == 0), F.lit(None)).otherwise(a + b)
    width = F.when(c.isNull() | d.isNull() | ((c + d) == 0), F.lit(None)).otherwise(c + d)
    parsed_time = ais_time("time_utc") if "time_utc" in df.columns else F.lit(None).cast("timestamp")

    s = df.select(
        clean_mmsi("MMSI").alias("MMSI"),
        clean_str("ShipName", ais_text=True).alias("ShipName"),
        F.coalesce(parsed_time, F.col("kafka_timestamp")).alias("static_time"),
        null_if(F.col("ImoNumber"), F.col("ImoNumber") == 0).alias("ImoNumber"),
        clean_str("CallSign", ais_text=True).alias("CallSign"),
        F.col("Type"),
        clean_str("Destination", ais_text=True).alias("Destination"),
        null_if(F.col("MaximumStaticDraught"), F.col("MaximumStaticDraught") == 0).alias("MaximumStaticDraught"),
        length.alias("Length"),
        width.alias("Width"),
    )

    return (
        s.filter(F.col("MMSI").isNotNull() & F.col("static_time").isNotNull())
        .withColumn("vessel_category", vessel_category(F.col("Type")))
        .withColumn("is_vessel", is_vessel(F.col("MMSI")))
        .select(
            "MMSI",
            "static_time",
            F.col("Type").alias("ship_type"),
            "vessel_category",
            "Length",
            "Width",
            "MaximumStaticDraught",
            F.lit(True).alias("has_static"),
        )
    )


def curate_weather(df: DataFrame) -> DataFrame:
    return (
        df.select(
            clean_str("station_id").alias("station_id"),
            F.date_trunc("minute", F.to_timestamp(F.col("timestamp"))).alias("minute"),
            F.round(F.col("latitude"), 6).alias("latitude"),
            F.round(F.col("longitude"), 6).alias("longitude"),
            F.round(F.col("wave_height"), 4).alias("wave_height"),
            "wave_direction",
            F.round(F.col("wave_period"), 4).alias("wave_period"),
            F.round(F.col("ocean_current_velocity"), 4).alias("ocean_current_velocity"),
            F.round(F.col("ocean_current_direction"), 4).alias("ocean_current_direction"),
            "sea_surface_temperature",
            F.round(F.col("sea_level_height_msl"), 4).alias("sea_level_height_msl"),
        )
        .filter(F.col("station_id").isNotNull() & F.col("minute").isNotNull())
        .withColumn("has_weather", F.lit(True))
    )


def curate_alerts(df: DataFrame) -> DataFrame:
    event_lower = F.lower(F.col("cap_event"))
    alert_upd = F.to_timestamp(F.col("alert_updated"))
    return (
        df.select(
            clean_str("alert_id").alias("alert_id"),
            alert_upd.alias("alert_updated"),
            clean_str("cap_link").alias("cap_link"),
            clean_str("cap_status").alias("cap_status"),
            clean_str("cap_msg_type").alias("cap_msg_type"),
            clean_str("cap_event").alias("cap_event"),
            clean_str("cap_severity").alias("cap_severity"),
            F.coalesce(F.to_timestamp(F.col("cap_onset")), alert_upd).alias("cap_onset"),
            F.to_timestamp(F.col("cap_expires")).alias("cap_expires"),
            clean_str("cap_area_desc").alias("cap_area_desc"),
            clean_str("cap_geocode").alias("cap_geocode"),
            clean_str("cap_polygon").alias("cap_polygon"),
            F.regexp_extract(F.col("cap_link"), r"feeds-([^/]+)/", 1).alias("country_feed"),
            (clean_str("cap_polygon").isNotNull()).alias("has_polygon"),
            event_lower.rlike(r"wind|coastal|flood|rain|storm|fog|wave|gale").alias("is_marine_relevant"),
        )
        .filter(F.col("alert_id").isNotNull() & F.col("alert_updated").isNotNull())
    )


def build_grid_lookup(spark: SparkSession, stations_df: DataFrame, max_km: float = MAX_STATION_KM) -> DataFrame:
    margin_cells = int(round((max_km / 111.0 + 0.5) * CELL))

    bounds = stations_df.agg(
        (F.min(F.round(F.col("station_lat") * CELL).cast("int")) - margin_cells).alias("min_lat"),
        (F.max(F.round(F.col("station_lat") * CELL).cast("int")) + margin_cells).alias("max_lat"),
        (F.min(F.round(F.col("station_lon") * CELL).cast("int")) - margin_cells).alias("min_lon"),
        (F.max(F.round(F.col("station_lon") * CELL).cast("int")) + margin_cells).alias("max_lon"),
    ).collect()[0]

    n_lat = bounds["max_lat"] - bounds["min_lat"] + 1
    n_lon = bounds["max_lon"] - bounds["min_lon"] + 1
    print(f"GRID SIZE: {n_lat} x {n_lon} = {n_lat * n_lon} cells, stations = {stations_df.count()}")

    lat_cells = spark.range(bounds["min_lat"], bounds["max_lat"] + 1).select(F.col("id").cast("int").alias("c_lat"))
    lon_cells = spark.range(bounds["min_lon"], bounds["max_lon"] + 1).select(F.col("id").cast("int").alias("c_lon"))

    cells = (
        lat_cells.crossJoin(lon_cells)
        .withColumn("lat", F.col("c_lat") / F.lit(float(CELL)))
        .withColumn("lon", F.col("c_lon") / F.lit(float(CELL)))
    )

    nearest = (
        cells.crossJoin(F.broadcast(stations_df))
        .withColumn("d", hav_km(F.col("lat"), F.col("lon"), F.col("station_lat"), F.col("station_lon")))
        .groupBy("c_lat", "c_lon")
        .agg(F.min(F.struct("d", "station_id")).alias("n"))
        .select("c_lat", "c_lon", F.col("n.station_id").alias("grid_station_id"))
    )

    return nearest.cache()


def attach_nearest_station_stream(
    df: DataFrame,
    nearest_grid_df: DataFrame,
    stations_df: DataFrame,
    max_km: float = MAX_STATION_KM,
    lat: str = "Latitude",
    lon: str = "Longitude",
    prefix: str = "",
    valid=None,
) -> DataFrame:
    k_lat, k_lon, sid = f"{prefix}c_lat", f"{prefix}c_lon", f"{prefix}station_id"
    valid = F.col("has_position") if valid is None else valid

    grid_b = (
        nearest_grid_df
        .withColumnRenamed("c_lat", k_lat)
        .withColumnRenamed("c_lon", k_lon)
        .withColumnRenamed("grid_station_id", sid)
    )
    st_b = stations_df.withColumnRenamed("station_id", sid)

    p = (
        df.withColumn(k_lat, F.when(valid, F.round(F.col(lat) * CELL).cast("int")))
        .withColumn(k_lon, F.when(valid, F.round(F.col(lon) * CELL).cast("int")))
    )

    return (
        p.join(F.broadcast(grid_b), [k_lat, k_lon], "left")
        .join(F.broadcast(st_b), sid, "left")
        .withColumn(
            f"{prefix}dist_to_station_km",
            F.round(hav_km(F.col(lat), F.col(lon), F.col("station_lat"), F.col("station_lon")), 3),
        )
        .withColumn(f"{prefix}st_ok", F.when(F.col(f"{prefix}dist_to_station_km") <= max_km, F.col(sid)))
        .drop(k_lat, k_lon, "station_lat", "station_lon")
    )

ALERT_VERSIONS_SCHEMA = StructType([
    StructField("alert_key", StringType(), True),
    StructField("cap_event", StringType(), True),
    StructField("valid_from", TimestampType(), True),
    StructField("cap_onset", TimestampType(), True),
    StructField("valid_to", TimestampType(), True),
    StructField("severity_rank", IntegerType(), True),
])

STATION_ALERT_DIST_SCHEMA = StructType([
    StructField("alert_key", StringType(), True),
    StructField("station_id", StringType(), True),
    StructField("dist_km", DoubleType(), True),
])


class AlertSpatialResolver:
    """
    Utrzymuje w pamięci drivera stan aktywnych wersji alertów Meteoalarm oraz
    pre-kalkulowane odległości (dist_km) od stacji pogodowych do geometrii alertu.
    """

    DEFAULT_FAR_EXPIRY = pd.Timestamp.max

    def __init__(
        self,
        stations_pdf: pd.DataFrame,
        nuts_path: str,
        retention_margin: pd.Timedelta = pd.Timedelta(hours=2),
        max_unbounded_alert_age: pd.Timedelta = pd.Timedelta(hours=24),
    ):
        self._lock = threading.Lock()
        self._raw_versions = {}
        self._dist_cache = {}
        self._retention_margin = retention_margin
        self._max_unbounded_alert_age = max_unbounded_alert_age
        self._latest_event_ts: Optional[pd.Timestamp] = None

        self._station_ids = stations_pdf["station_id"].astype(str).reset_index(drop=True)
        self._station_pts = gpd.GeoSeries(
            gpd.points_from_xy(stations_pdf["station_lon"], stations_pdf["station_lat"]),
            crs="EPSG:4326",
        ).to_crs(METRIC_CRS)

        nuts = gpd.read_file(nuts_path)
        if nuts.crs is None:
            nuts = nuts.set_crs(METRIC_CRS)
        nuts = nuts[nuts["NUTS_ID"].str.len() == 5].to_crs(METRIC_CRS)
        self._nuts_geom = dict(zip(nuts["NUTS_ID"], nuts.geometry))

    def _parse_polygon(self, s: str):
        try:
            ring = []
            for p in (s or "").split():
                lat, lon = map(float, p.split(","))
                ring.append((lon, lat))
            if len(ring) < 3:
                return None
            return (
                gpd.GeoSeries([Polygon(ring).buffer(0)], crs="EPSG:4326")
                .to_crs(METRIC_CRS)
                .iloc[0]
            )
        except ValueError:
            return None

    def _parse_geocode(self, s: str):
        codes = {
            NUTS_LEGACY_MAP.get(c, c)
            for c in re.findall(r"[A-Z]{2}[A-Z0-9]{3}", s or "")
        }
        geoms = [self._nuts_geom[c] for c in codes if c in self._nuts_geom]
        return unary_union(geoms) if geoms else None

    def _compute_distances(self, alert_key: str, cap_polygon: str, cap_geocode: str):
        g = self._parse_polygon(cap_polygon)
        if g is None:
            g = self._parse_geocode(cap_geocode)
        if g is None:
            return None
        return pd.DataFrame({
            "alert_key": alert_key,
            "station_id": self._station_ids,
            "dist_km": self._station_pts.distance(g).to_numpy() / 1000.0,
        })

    @staticmethod
    def _severity_rank(sev: str) -> int:
        s = (sev or "").strip().lower()
        return {"extreme": 4, "severe": 3, "moderate": 2, "minor": 1}.get(s, 0)

    def update(self, new_alerts_pdf: pd.DataFrame, reference_time: Optional[pd.Timestamp] = None):

        far = self.DEFAULT_FAR_EXPIRY

        with self._lock:
            if reference_time is not None and pd.notna(reference_time):
                ref_ts = pd.to_datetime(reference_time)
                if self._latest_event_ts is None or ref_ts > self._latest_event_ts:
                    self._latest_event_ts = ref_ts

            if not new_alerts_pdf.empty:
                for row in new_alerts_pdf.itertuples(index=False):
                    upd = pd.to_datetime(row.alert_updated)
                    if pd.isna(upd) or not row.alert_id:
                        continue

                    raw_key = f"{row.alert_id}|{upd.strftime('%Y-%m-%d %H:%M:%S')}"
                    alert_key = hashlib.sha1(raw_key.encode("utf-8")).hexdigest()

                    if alert_key in self._raw_versions:
                        continue

                    has_explicit_expiry = pd.notna(row.cap_expires)
                    onset = pd.to_datetime(row.cap_onset) if pd.notna(row.cap_onset) else upd
                    expires = pd.to_datetime(row.cap_expires) if has_explicit_expiry else far
                    msg_type = (row.cap_msg_type or "").lower()

                    self._raw_versions[alert_key] = {
                        "alert_key": alert_key,
                        "alert_id": row.alert_id,
                        "cap_event": row.cap_event,
                        "valid_from": upd,
                        "cap_onset": onset,
                        "cap_expires": expires,
                        "has_explicit_expiry": has_explicit_expiry,
                        "is_cancel": "cancel" in msg_type,
                        "severity_rank": self._severity_rank(row.cap_severity),
                    }
                    self._dist_cache[alert_key] = self._compute_distances(
                        alert_key, row.cap_polygon, row.cap_geocode
                    )

            by_id = {}
            for v in self._raw_versions.values():
                by_id.setdefault(v["alert_id"], []).append(v)

            for versions in by_id.values():
                versions.sort(key=lambda x: x["valid_from"])
                for i, v in enumerate(versions):
                    if v["is_cancel"]:
                        v["valid_to"] = v["valid_from"]
                    else:
                        next_upd = versions[i + 1]["valid_from"] if i + 1 < len(versions) else far
                        v["valid_to"] = min(v["cap_expires"], next_upd)

            if self._latest_event_ts is not None:
                anchor_ts = self._latest_event_ts
            elif self._raw_versions:
                anchor_ts = max(v["valid_from"] for v in self._raw_versions.values())
            else:
                anchor_ts = None

            if anchor_ts is not None:
                prune_before = anchor_ts - self._retention_margin
                unbounded_cutoff = anchor_ts - self._max_unbounded_alert_age

                expired_keys = []
                for k, v in self._raw_versions.items():
                    expired_by_window = v["valid_to"] < prune_before
                    missing_or_far_expiry = (not v["has_explicit_expiry"]) or (v["cap_expires"] >= far)
                    stale_unbounded = missing_or_far_expiry and (v["valid_from"] < unbounded_cutoff)

                    if expired_by_window or stale_unbounded:
                        expired_keys.append(k)

                for k in expired_keys:
                    self._raw_versions.pop(k, None)
                    self._dist_cache.pop(k, None)


    def snapshot(self):
        with self._lock:
            if not self._raw_versions:
                return (
                    pd.DataFrame(columns=[f.name for f in ALERT_VERSIONS_SCHEMA.fields]),
                    pd.DataFrame(columns=[f.name for f in STATION_ALERT_DIST_SCHEMA.fields]),
                )

            av_rows = [
                {
                    "alert_key": v["alert_key"],
                    "cap_event": v["cap_event"],
                    "valid_from": v["valid_from"],
                    "cap_onset": v["cap_onset"],
                    "valid_to": v["valid_to"],
                    "severity_rank": v["severity_rank"],
                }
                for v in self._raw_versions.values()
            ]
            av_pdf = pd.DataFrame(av_rows)

            dist_frames = [df for df in self._dist_cache.values() if df is not None]
            sad_pdf = (
                pd.concat(dist_frames, ignore_index=True)
                if dist_frames
                else pd.DataFrame(columns=[f.name for f in STATION_ALERT_DIST_SCHEMA.fields])
            )
            return av_pdf, sad_pdf


def _alerts_at_batch(core: DataFrame, station_col: str, av_t: DataFrame, sad: DataFrame, upcoming_h: int) -> DataFrame:
    keys = core.select("MMSI", "time_utc", F.col(station_col).alias("station_id"))
    j = keys.join(
        F.broadcast(av_t),
        (F.col("time_utc") >= F.col("valid_from"))
        & (F.col("time_utc") < F.col("valid_to"))
        & (F.col("cap_onset").cast("long") <= F.col("time_utc").cast("long") + upcoming_h * 3600),
    )
    return (
        j.join(F.broadcast(sad), ["alert_key", "station_id"], "left")
        if sad is not None
        else j.withColumn("dist_km", F.lit(None).cast("double"))
    )


def attach_alerts_batch(
    core: DataFrame,
    av_df: DataFrame,
    sad_df: DataFrame,
    upcoming_h: int = UPCOMING_HOURS,
    horizons=RISK_HORIZONS_MIN,
) -> DataFrame:
    """1:1 z attach_alerts w enrich.py dla micro-batcha."""
    has_alerts = av_df is not None and not av_df.isEmpty()
    has_sad = sad_df is not None and not sad_df.isEmpty()

    if has_alerts:
        sad = sad_df if has_sad else None
        j = _alerts_at_batch(core, "st_ok", av_df, sad, upcoming_h)
        act = F.col("cap_onset") <= F.col("time_utc")
        agg = j.groupBy("MMSI", "time_utc").agg(
            F.sum(F.when(act, 1).otherwise(0)).alias("n_active_alerts"),
            F.sum(F.when(~act, 1).otherwise(0)).alias("n_upcoming_alerts"),
            F.max(F.when(act, F.col("severity_rank"))).alias("max_active_severity"),
            F.min(F.when(act, F.col("dist_km"))).alias("dist_to_active_alert_km"),
            F.min(F.when(~act, (F.col("cap_onset").cast("long") - F.col("time_utc").cast("long")) / 3600.0)).alias("hours_to_onset"),
            F.concat_ws(",", F.sort_array(F.collect_set(F.when(act, F.col("cap_event"))))).alias("active_alert_events"),
        )
        out = core.join(agg, ["MMSI", "time_utc"], "left")

        for h in horizons:
            agg_h = (
                _alerts_at_batch(core, f"h{h}_st_ok", av_df, sad, 0)
                .groupBy("MMSI", "time_utc")
                .agg(
                    F.max("severity_rank").alias(f"h{h}_max_active_severity"),
                    F.min("dist_km").alias(f"h{h}_dist_to_active_alert_km"),
                )
            )
            out = out.join(agg_h, ["MMSI", "time_utc"], "left")
    else:
        out = (
            core.withColumn("n_active_alerts", F.lit(0))
            .withColumn("n_upcoming_alerts", F.lit(0))
            .withColumn("max_active_severity", F.lit(0))
            .withColumn("dist_to_active_alert_km", F.lit(None))
            .withColumn("hours_to_onset", F.lit(None))
            .withColumn("active_alert_events", F.lit(None))
        )
        for h in horizons:
            out = out.withColumn(f"h{h}_max_active_severity", F.lit(0)).withColumn(
                f"h{h}_dist_to_active_alert_km", F.lit(None)
            )

    fill = {"n_active_alerts": 0, "n_upcoming_alerts": 0, "max_active_severity": 0}
    types = {
        "n_active_alerts": "int",
        "n_upcoming_alerts": "int",
        "max_active_severity": "int",
        "dist_to_active_alert_km": "double",
        "hours_to_onset": "double",
        "active_alert_events": "string",
    }
    for h in horizons:
        fill[f"h{h}_max_active_severity"] = 0
        types[f"h{h}_max_active_severity"] = "int"
        types[f"h{h}_dist_to_active_alert_km"] = "double"

    out = (
        out.fillna(fill)
        .withColumn("active_alert_events", F.when(F.length("active_alert_events") > 0, F.col("active_alert_events")))
        .withColumn("has_active_alert", F.col("n_active_alerts") > 0)
        .withColumn(
            "alert_status",
            F.when(F.col("n_active_alerts") > 0, "active")
            .when(F.col("n_upcoming_alerts") > 0, "upcoming")
            .otherwise("none"),
        )
    )
    for c, t in types.items():
        out = out.withColumn(c, F.col(c).cast(t))
    return out


def build_positions_with_static_stream(
    spark: SparkSession,
    pos_df: DataFrame,
    static_df: DataFrame,
    stations_static_df: DataFrame,
    max_station_km: float = MAX_STATION_KM,
    horizons=RISK_HORIZONS_MIN,
) -> DataFrame:
    nearest_grid_df = build_grid_lookup(spark, stations_static_df, max_station_km)

    core = attach_nearest_station_stream(pos_df, nearest_grid_df, stations_static_df, max_station_km)
    for h in horizons:
        core = add_projection(core, h)
        core = attach_nearest_station_stream(
            core,
            nearest_grid_df,
            stations_static_df,
            max_station_km,
            lat=f"h{h}_lat",
            lon=f"h{h}_lon",
            prefix=f"h{h}_",
            valid=F.col("has_position") & F.col(f"h{h}_lat").isNotNull(),
        )

    pos_events = (
        core
        .withColumn("event_type", F.lit("POS"))
        .withColumn("event_ts", F.col("time_utc"))
    )

    static_events = (
        static_df
        .withColumn("event_type", F.lit("STATIC"))
        .withColumn("event_ts", F.col("static_time"))
        .drop("static_time", "has_static")
    )

    combined_events = (
        pos_events.unionByName(static_events, allowMissingColumns=True)
        .withWatermark("event_ts", "15 minutes")
    )

    return (
        combined_events
        .groupBy("MMSI")
        .applyInPandasWithState(
            func=_enrich_vessel_state,
            outputStructType=ENRICHED_POS_SCHEMA,
            stateStructType=STATIC_STATE_SCHEMA,
            outputMode="append",
            timeoutConf=GroupStateTimeout.NoTimeout,
        )
    )


def enrich_batch_with_weather_and_risk(
    pos_batch_df: DataFrame,
    weather_snapshot_df: DataFrame,
    alert_versions_df: DataFrame = None,
    station_alert_dist_df: DataFrame = None,
    horizons=RISK_HORIZONS_MIN,
) -> DataFrame:
    """
    Wykonywane wewnątrz foreachBatch na statycznych DataFrame'ach!
    Łączy pozycje z buforem pogody oraz alertami Meteoalarm (1:1 z enrich.py i risk.py).
    """

    core = (
        pos_batch_df
        .dropDuplicates(["MMSI", "time_utc"])
        .withColumn("minute", F.date_trunc("minute", F.col("time_utc")))
    )

    wx = (
        weather_snapshot_df
        .select("station_id", "minute", *WX_COLS)
        .dropDuplicates(["station_id", "minute"])
        .withColumnRenamed("station_id", "st_ok")
        .withColumn("has_weather", F.lit(True))
    )

    core1 = core.join(F.broadcast(wx), ["st_ok", "minute"], "left")

    for h in horizons:
        ahead_wx = wx.select(
            F.col("st_ok").alias(f"h{h}_st_ok"),
            "minute",
            F.col("wave_height").alias(f"h{h}_wave_height"),
            F.col("wave_period").alias(f"h{h}_wave_period"),
            F.col("ocean_current_velocity").alias(f"h{h}_ocean_current_velocity"),
        )
        core1 = core1.join(F.broadcast(ahead_wx), [f"h{h}_st_ok", "minute"], "left")

    out = attach_alerts_batch(core1, alert_versions_df, station_alert_dist_df, UPCOMING_HOURS, horizons)

    out = (
        out
        .withColumn("has_static", F.coalesce(F.col("has_static"), F.lit(False)))
        .withColumn("vessel_category", F.coalesce(F.col("vessel_category"), F.lit("unknown")))
        .withColumn("has_weather", F.coalesce(F.col("has_weather"), F.lit(False)))
    )

    return add_risk_all(out, horizons).drop("st_ok", "minute")

def compute_rolling_features(df_enriched: DataFrame) -> DataFrame:
    # TODO: Add feature engineering features
    return df_enriched


def run_model_inference(df_features: DataFrame) -> DataFrame:
    # TODO: Load the model and add the online inference
    return df_features