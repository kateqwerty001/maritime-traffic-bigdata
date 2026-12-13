
# ---- paths
HDFS = "hdfs://namenode:9000"
CUR = f"{HDFS}/datalake/curated"
ENR = f"{HDFS}/datalake/enriched"
NUTS_PATH = "/data/geo/NUTS_RG_20M_2024_3035.geojson"   # path visible to the Spark driver

# ---- spatial matching (enrich)
MAX_STATION_KM = 20     # vessel gets weather/alerts only if its nearest station is closer than this
CELL = 100              # nearest-station lookup grid = 1/CELL degree (~1 km)
METRIC_CRS = "EPSG:3035"  # ETRS89-LAEA, distances in metres

# ---- weather
WX_COLS = ["wave_height", "wave_direction", "wave_period", "ocean_current_velocity",
           "ocean_current_direction", "sea_surface_temperature", "sea_level_height_msl"]

# ---- alerts
UPCOMING_HOURS = 24     # announced alerts with onset within this many hours count as "upcoming"
NUTS_LEGACY_MAP = {     # old (pre-2016) French NUTS3 codes -> NUTS 2024
    "FR251": "FRD11",   # Calvados
    "FR252": "FRD12",   # Manche
    "FR522": "FRH02",   # Finistere
}

# ---- AIS tracks
MOVING_KN = 0.5         # SOG above this = vessel is moving
GAP_S = 3600            # report gap longer than this splits a track
BUCKET_S = 300          # time grid for features/targets (5 min)

# ---- Spark
SHUFFLE_PARTITIONS = 16

# ---- risk (rule-based)
WAVE_LIMITS_M = (2.5, 4.0, 6.0)        # wave height [m] -> level 1, 2, 3 (Douglas sea state 5, 6, 7)
STEEP_WAVE_RATIO = 0.05                # H / (1.56 T^2); steeper sea raises wave level by one
CURRENT_LIMITS_KMH = (3.5, 5.5)        # current [km/h] -> level 1, 2 (EDA: p90 = 3.5, p99 = 5.5)
ALERT_NEAR_KM = 20.0                   # an active alert counts only within this distance
RISK_HORIZONS_MIN = [30, 60]           # look-ahead horizons [min]
HIGH_LEVEL = 2                         # level from which a position is a "hazard" (high / extreme)

# ---- Machine Learning paths
FEAT = f"{HDFS}/datalake/features"
MODELS = f"{HDFS}/datalake/models"
METRICS = f"{HDFS}/datalake/metrics"


# ---- Machine Learning parameters
ML_HORIZON_MIN = 15
ML_LOOKBACK_MIN = 15

SOG_CHANGE_THRESHOLD_KN = 2.0
COG_CHANGE_THRESHOLD_DEG = 20.0

ML_SEED = 42


# ---- Manoeuvre type labels
MANOEUVRE_LABELS = {
    0: "no_manoeuvre",
    1: "speed_change",
    2: "course_change",
    3: "combined_change",
}