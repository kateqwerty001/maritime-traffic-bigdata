"""
risk.py -- rule-based risk of a vessel position (stateless, no I/O).

Pure functions of Spark columns: no joins, windows or actions, so the same code runs on
batch DataFrames (enrich / features / dashboard queries) and on streaming micro-batches.

Risk level 0-3 (low / moderate / high / extreme) is the WORST of three components:
  wave   : wave_height [m] in Douglas-scale classes, +1 level when the sea is steep (short period)
  current: ocean_current_velocity [km/h]
  alert  : Meteoalarm severity of an active alert, only if the alert area is near (ALERT_NEAR_KM)

Input columns for one point (prefix "" = current position, "h30_" = position projected 30 min ahead):
  {p}wave_height, {p}wave_period, {p}ocean_current_velocity, {p}max_active_severity, {p}dist_to_active_alert_km
"""
from pyspark.sql import functions as F

from common.config import (ALERT_NEAR_KM, CURRENT_LIMITS_KMH, HIGH_LEVEL, RISK_HORIZONS_MIN,
                           STEEP_WAVE_RATIO, WAVE_LIMITS_M)

RISK_LABELS = ["low", "moderate", "high", "extreme"]
EARTH_R_KM = 6371.0088
KMH_PER_KN = 1.852


# ---------------------------------------------------------------- components
def _level(col, limits):
    """0 below limits[0], +1 for every limit reached. NULL input -> NULL."""
    lvl = F.lit(0)
    for lim in limits:
        lvl = lvl + F.when(col >= lim, 1).otherwise(0)
    return F.when(col.isNull(), F.lit(None).cast("int")).otherwise(lvl)


def wave_level(height, period):
    """Douglas classes on wave height (2.5 / 4 / 6 m); steep sea (H / (1.56 T^2) >= ratio) adds one level."""
    base = _level(height, WAVE_LIMITS_M)
    steepness = F.when(period > 0, height / (1.56 * period * period))
    return F.when((base >= 1) & (steepness >= STEEP_WAVE_RATIO), F.least(base + 1, F.lit(3))).otherwise(base)


def current_level(velocity_kmh):
    return _level(velocity_kmh, CURRENT_LIMITS_KMH)


def alert_level(severity_rank, dist_km):
    """Meteoalarm rank 1..4 (minor..extreme) -> level 0..3; counts only within ALERT_NEAR_KM."""
    lvl = F.least(F.greatest(F.coalesce(severity_rank, F.lit(0)) - 1, F.lit(0)), F.lit(3))
    return F.when(dist_km <= ALERT_NEAR_KM, lvl).otherwise(F.lit(0))


# ---------------------------------------------------------------- risk of a point
def add_risk(df, prefix=""):
    """Adds {p}risk_wave, {p}risk_current, {p}risk_alert, {p}risk_level, {p}risk_label,
    {p}risk_driver, {p}risk_known (weather available at this point)."""
    p = prefix
    wave = F.coalesce(wave_level(F.col(f"{p}wave_height"), F.col(f"{p}wave_period")), F.lit(0))
    cur = F.coalesce(current_level(F.col(f"{p}ocean_current_velocity")), F.lit(0))
    alert = alert_level(F.col(f"{p}max_active_severity"), F.col(f"{p}dist_to_active_alert_km"))
    level = F.greatest(wave, cur, alert)
    labels = F.array(*[F.lit(x) for x in RISK_LABELS])
    return (df.withColumn(f"{p}risk_wave", wave)
              .withColumn(f"{p}risk_current", cur)
              .withColumn(f"{p}risk_alert", alert)
              .withColumn(f"{p}risk_level", level)
              .withColumn(f"{p}risk_label", F.element_at(labels, level + 1))
              .withColumn(f"{p}risk_driver",
                          F.when(level == 0, F.lit(None).cast("string"))
                           .when(alert == level, "alert").when(wave == level, "wave").otherwise("current"))
              .withColumn(f"{p}risk_known", F.col(f"{p}wave_height").isNotNull()))


# ---------------------------------------------------------------- look-ahead
def add_projection(df, minutes, lat="Latitude", lon="Longitude", sog="Sog", cog="Cog"):
    """Dead reckoning: position after `minutes` if SOG [kn] and COG [deg] stay constant.
    Adds h{minutes}_lat, h{minutes}_lon (NULL when SOG/COG unknown)."""
    p = f"h{minutes}_"
    d = F.col(sog) * KMH_PER_KN * (minutes / 60.0) / EARTH_R_KM          # angular distance [rad]
    brg = F.radians(F.col(cog))
    lat1, lon1 = F.radians(F.col(lat)), F.radians(F.col(lon))
    lat2 = F.asin(F.sin(lat1) * F.cos(d) + F.cos(lat1) * F.sin(d) * F.cos(brg))
    lon2 = lon1 + F.atan2(F.sin(brg) * F.sin(d) * F.cos(lat1), F.cos(d) - F.sin(lat1) * F.sin(lat2))
    null = F.lit(None).cast("double")
    return (df.withColumn(f"{p}lat", F.nanvl(F.degrees(lat2), null))                       # NaN -> NULL
              .withColumn(f"{p}lon", F.nanvl(((F.degrees(lon2) + 540) % 360) - 180, null)))


def add_risk_status(df, horizons=RISK_HORIZONS_MIN):
    """Message type per record. Needs risk_level (add_risk) and, for the look-ahead, h{H}_risk_level and
    h{H}_risk_known for every horizon (add_projection -> conditions at projected point -> add_risk(prefix)).
    A horizon with no weather at the projected point is ignored; if none is known, ahead = now."""
    hs = [h for h in horizons if f"h{h}_risk_level" in df.columns]
    known_lv = [F.when(F.col(f"h{h}_risk_known"), F.col(f"h{h}_risk_level")) for h in hs]
    ahead_max = (F.greatest(*known_lv) if len(known_lv) > 1
                 else known_lv[0] if known_lv else F.lit(None).cast("int"))
    now = F.col("risk_level")
    ahead = F.coalesce(ahead_max, now)
    return (df.withColumn("risk_level_ahead", ahead)
              .withColumn("risk_ahead_known", ahead_max.isNotNull())
              .withColumn("risk_trend", F.signum(ahead - now).cast("int"))      # -1 easing, 0 same, 1 worsening
              .withColumn("risk_status",
                          F.when(now >= HIGH_LEVEL, F.when(ahead < now, "leaving_hazard").otherwise("in_hazard"))
                           .when(ahead >= HIGH_LEVEL, "approaching_hazard")
                           .when(F.greatest(now, ahead) >= 1, "watch")
                           .when(~F.col("risk_known"), "no_data")
                           .otherwise("clear")))


# ---------------------------------------------------------------- everything in one call
def add_risk_all(df, horizons=RISK_HORIZONS_MIN):
    """Risk now + risk at every projected point + message type.
    Keeps only compact outputs: per-horizon helper columns (projected position, station, conditions,
    component levels) are dropped after use, so nothing is stored twice."""
    out = add_risk(df)
    for h in horizons:
        out = add_risk(out, prefix=f"h{h}_")
    out = add_risk_status(out, horizons)
    helpers = ["lat", "lon", "station_id", "dist_to_station_km", "st_ok", "wave_height", "wave_period",
               "ocean_current_velocity", "max_active_severity", "dist_to_active_alert_km",
               "risk_wave", "risk_current", "risk_alert", "risk_label", "risk_driver"]
    return out.drop(*[f"h{h}_{c}" for h in horizons for c in helpers])