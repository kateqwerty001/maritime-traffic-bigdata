"""
hbase_schema.py -- HBase serving table for enriched AIS positions (single source of truth).

Written by streaming_pipeline.py (one row per vessel position), read by dashboards / APIs.

Row key   : <MMSI 9 chars>#<10^16 - 1 - epoch_micros(time_utc), 16 digits>
            -> all positions of a vessel are contiguous, newest first (scan with prefix "<MMSI>#").
            Writes spread over vessels (MMSI leads), so no single-region hotspot.
            Deterministic -> a replayed micro-batch overwrites the same cells (idempotent).
Families  : e = enriched position (everything enrich.py produces)
            f = features         (placeholder, empty until feature engineering is implemented)
            p = model prediction (placeholder, empty until online inference is implemented)
Qualifier : the column name, unchanged (readable in `hbase shell`).
Values    : UTF-8 text of Spark CAST(col AS STRING); timestamps in UTC ("2026-11-19 00:49:56.809321"),
            booleans "true"/"false". NULL -> cell not written (sparse row).
Versions  : 1 per cell, no TTL (to be decided, see docs/hbase_schema.md).
"""
from common.config import RISK_HORIZONS_MIN, WX_COLS

# ---- connection (Thrift server of the `hbase` container in docker-compose)
HBASE_HOST = "hbase"
HBASE_THRIFT_PORT = 9090

# ---- table
TABLE = "ais_positions"

CF_ENRICHED = "e"
CF_FEATURES = "f"
CF_PREDICTION = "p"

FAMILIES = {
    CF_ENRICHED: dict(max_versions=1),
    CF_FEATURES: dict(max_versions=1),
    CF_PREDICTION: dict(max_versions=1),
}

# ---- row key
ROWKEY_SEP = "#"
ROWKEY_TS_DIGITS = 16
ROWKEY_MAX_US = 10 ** ROWKEY_TS_DIGITS - 1

# ---- columns per family
ENRICHED_COLUMNS = [
    # AIS position report (curated)
    "MMSI", "ShipName", "time_utc", "MessageID", "RepeatIndicator", "NavigationalStatus",
    "RateOfTurn", "Sog", "PositionAccuracy", "Longitude", "Latitude", "Cog", "TrueHeading",
    "Timestamp", "SpecialManoeuvreIndicator",
    "is_vessel", "has_position", "is_moving",
    # lineage
    "kafka_partition", "kafka_offset", "kafka_ts", "ingest_ts", "ingest_dt", "dt",
    # vessel static
    "ship_type", "vessel_category", "Length", "Width", "MaximumStaticDraught", "has_static",
    # nearest weather station + weather
    "station_id", "dist_to_station_km", *WX_COLS, "has_weather",
    # Meteoalarm alerts
    "n_active_alerts", "n_upcoming_alerts", "max_active_severity", "dist_to_active_alert_km",
    "hours_to_onset", "active_alert_events", "has_active_alert", "alert_status",
    # rule-based risk now, at every look-ahead horizon, and the resulting status
    "risk_wave", "risk_current", "risk_alert", "risk_level", "risk_label", "risk_driver", "risk_known",
    *[f"h{h}_{c}" for h in RISK_HORIZONS_MIN for c in ("risk_level", "risk_known")],
    "risk_level_ahead", "risk_ahead_known", "risk_trend", "risk_status",
]

# TODO(feature engineering): list the columns compute_rolling_features() adds.
FEATURE_COLUMNS = []

# TODO(model): list the columns run_model_inference() adds (e.g. predicted class, probability,
# model version).
PREDICTION_COLUMNS = []


def column_family_map():
    """column name -> column family."""
    m = {c: CF_ENRICHED for c in ENRICHED_COLUMNS}
    m.update({c: CF_FEATURES for c in FEATURE_COLUMNS})
    m.update({c: CF_PREDICTION for c in PREDICTION_COLUMNS})
    return m
