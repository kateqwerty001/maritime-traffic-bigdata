"""Settings read from the environment, plus the data layout the dashboard expects."""
import os

# HBase (Thrift), written by the streaming job
HBASE_HOST = os.getenv("HBASE_HOST", "hbase")
LATEST_TABLE = "vessels_latest"  # one row per vessel: its latest enriched report as JSON
POSITIONS_TABLE = "ais_positions"  # every report, row key <MMSI>#<reversed time>

# HDFS (WebHDFS), written by enrich.py
HDFS_HOST = os.getenv("HDFS_HOST", "namenode")
HDFS_WEB_PORT = int(os.getenv("HDFS_WEB_PORT", "9870"))
ENRICHED_PATH = "/datalake/enriched/ais_positions"
LOCAL_DATA_PATH = os.getenv("LOCAL_DATA_PATH")  # optional: read a local Parquet folder instead of HDFS

# Hive (Spark Thrift Server): batch views for the History view, built by hive/batch_views.sql
HIVE_HOST = os.getenv("HIVE_HOST", "spark-thrift")
HIVE_PORT = int(os.getenv("HIVE_PORT", "10000"))
HIVE_DB = "maritime"

# Station weather (History map), written by curate.py: one reading per station per minute
WEATHER_PATH = "/datalake/curated/weather"
LOCAL_WEATHER_PATH = os.getenv("LOCAL_WEATHER_PATH")  # optional: local copy of curated/weather
WX_VARS = {  # weather-driven sea state only: column -> (label, unit, colour scale kind: seq / cyc / temp)
    "wave_height": ("Wave height", "m", "seq"),
    "wave_period": ("Wave period", "s", "seq"),
    "wave_direction": ("Wave direction", "°", "cyc"),
    "ocean_current_velocity": ("Current speed", "km/h", "seq"),
    "ocean_current_direction": ("Current direction", "°", "cyc"),
    "sea_surface_temperature": ("Sea surface temperature", "°C", "temp"),
}
WX_FIXED_RANGE = {  # colour ranges tied to the risk rules (common/risk.py); others come from the data
    "wave_height": (0.0, 6.0),             # 6 m = risk level 3
    "ocean_current_velocity": (0.0, 5.5),  # 5.5 km/h = risk level 2
    "wave_direction": (0.0, 360.0),
    "ocean_current_direction": (0.0, 360.0),
}

# Columns the dashboard reads
COLUMNS = [
    "MMSI", "ShipName", "time_utc", "Latitude", "Longitude", "Sog", "Cog",
    "is_vessel", "has_position", "vessel_category", "Length",
    "wave_height", "wave_period", "ocean_current_velocity",
    "alert_status", "active_alert_events", "dist_to_active_alert_km",
    "risk_level", "risk_level_ahead", "risk_driver", "risk_known", "risk_status",
    # risk breakdown (vessel card, alert feed)
    "risk_wave", "risk_current", "risk_alert", "h30_risk_level", "h60_risk_level", "h30_risk_known",
    "h60_risk_known", "risk_trend", "risk_ahead_known", "max_active_severity", "hours_to_onset", "n_upcoming_alerts",
]
NUMERIC = ["Latitude", "Longitude", "Sog", "Cog", "Length", "wave_height", "wave_period", "ocean_current_velocity",
           "dist_to_active_alert_km", "risk_level", "risk_level_ahead",
           "risk_wave", "risk_current", "risk_alert", "h30_risk_level", "h60_risk_level", "risk_trend",
           "max_active_severity", "hours_to_onset", "n_upcoming_alerts"]

# Rule-based risk levels (spark/jobs/common/config.py; the dashboard container does not see the Spark code)
RISK_LABELS = ["low", "moderate", "high", "extreme"]
HIGH_LEVEL = 2  # from this level a position is a hazard

# Vessel types offered in the filter before any data is loaded
DEFAULT_VESSEL_TYPES = ["cargo", "tanker", "passenger", "fishing", "tug", "sailing", "pleasure", "high_speed",
                        "other", "unknown"]
