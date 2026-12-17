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

# Columns the dashboard reads
COLUMNS = [
    "MMSI", "ShipName", "time_utc", "Latitude", "Longitude", "Sog", "Cog",
    "is_vessel", "has_position", "vessel_category", "Length",
    "wave_height", "wave_period", "ocean_current_velocity",
    "alert_status", "active_alert_events", "dist_to_active_alert_km",
    "risk_level", "risk_level_ahead", "risk_driver", "risk_known", "risk_status",
]
NUMERIC = ["Latitude", "Longitude", "Sog", "Cog", "Length", "wave_height", "wave_period", "ocean_current_velocity",
           "dist_to_active_alert_km", "risk_level", "risk_level_ahead"]

# Vessel types offered in the filter before any data is loaded
DEFAULT_VESSEL_TYPES = ["cargo", "tanker", "passenger", "fishing", "tug", "sailing", "pleasure", "high_speed",
                        "other", "unknown"]
