"""Archive data: enriched Parquet written by enrich.py, read from HDFS through WebHDFS.
Used by the Replay view, and by History when Hive (hive_client) is not reachable. Loaded once and kept in memory."""
import os
import shutil
import tempfile
from concurrent.futures import ThreadPoolExecutor

import fsspec
import numpy as np
import pandas as pd
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import streamlit as st

from config import (COLUMNS, ENRICHED_PATH, HDFS_HOST, HDFS_WEB_PORT, LOCAL_DATA_PATH, LOCAL_WEATHER_PATH,
                    WEATHER_PATH, WX_FIXED_RANGE, WX_VARS)

WX_FILE_COLS = ["station_id", "timestamp", "latitude", "longitude", *WX_VARS]


def _read(path):
    df = ds.dataset(path, format="parquet", partitioning="hive").to_table(columns=COLUMNS).to_pandas()
    df = df[df["is_vessel"].fillna(False).astype(bool) & df["has_position"].fillna(False).astype(bool)]
    df = df.drop(columns=["is_vessel", "has_position"]).drop_duplicates(["MMSI", "time_utc"])
    df["time_utc"] = pd.to_datetime(df["time_utc"]).astype("datetime64[ns]")
    df["ShipName"] = df["ShipName"].fillna(df["MMSI"])
    df["vessel_category"] = df["vessel_category"].fillna("unknown")
    return df.sort_values("time_utc").reset_index(drop=True)


@st.cache_resource(show_spinner="Loading enriched data from HDFS...")
def get_positions():
    """All enriched position reports, sorted by time. Restart the dashboard to pick up a new enrich run."""
    if LOCAL_DATA_PATH:
        return _read(LOCAL_DATA_PATH)
    fs = fsspec.filesystem("webhdfs", host=HDFS_HOST, port=HDFS_WEB_PORT, user="root")
    tmp = tempfile.mkdtemp(prefix="enriched-")
    try:
        files = [f for f in fs.find(ENRICHED_PATH) if f.endswith(".parquet")]
        if not files:
            raise FileNotFoundError(f"No parquet files in hdfs:{ENRICHED_PATH}. Run enrich.py first.")
        for f in files:
            target = os.path.join(tmp, os.path.relpath(f, ENRICHED_PATH))
            os.makedirs(os.path.dirname(target), exist_ok=True)
            fs.get_file(f, target)
        return _read(tmp)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def get_snapshot(t, window_min):
    """Latest position of every vessel heard from in (t - window, t]."""
    df = get_positions()
    lo = df["time_utc"].searchsorted(t - pd.Timedelta(minutes=window_min), side="right")
    hi = df["time_utc"].searchsorted(t, side="right")
    return df.iloc[lo:hi].drop_duplicates("MMSI", keep="last").copy()


def get_track(mmsi, t, hours):
    """Reports of one vessel in the `hours` before t."""
    df = get_positions()
    m = (df["MMSI"] == mmsi) & (df["time_utc"] <= t) & (df["time_utc"] > t - pd.Timedelta(hours=hours))
    return df[m]


@st.cache_data
def get_months():
    """Months present in the archive, newest first, as 'YYYY-MM'."""
    return sorted(get_positions()["time_utc"].dt.strftime("%Y-%m").unique(), reverse=True)


@st.cache_data(show_spinner="Computing history...")
def get_history(month=None):
    """All History aggregates; month='YYYY-MM' limits them to that month, None = whole archive.
    Fallback for hive_client.get_history, which reads the same figures from the batch views."""
    df = get_positions()
    if month:
        df = df[df["time_utc"].dt.strftime("%Y-%m") == month]
    h = df[["MMSI", "time_utc", "vessel_category", "risk_status", "Sog", "Cog", "Latitude", "Longitude",
            "risk_level", "risk_known"]].copy()
    h["day"] = h["time_utc"].dt.floor("D")
    h["hour"] = h["time_utc"].dt.floor("h")

    hourly = h.groupby("hour")["MMSI"].nunique().groupby(lambda x: x.hour).mean().rename("vessels")
    hourly = hourly.rename_axis("hour").reset_index()
    daily = h.groupby(["day", "risk_status"])["MMSI"].nunique().rename("vessels").reset_index()

    s = h.sort_values(["MMSI", "time_utc"])
    g = s.groupby("MMSI")
    gap = g["time_utc"].diff()
    turn = ((s["Cog"] - g["Cog"].shift() + 180) % 360 - 180).abs()
    s["course_change"] = turn.where(gap <= pd.Timedelta(minutes=10))
    s = s[(s["Sog"] > 0.5) & s["risk_known"].fillna(False).astype(bool)].copy()
    s["conditions"] = np.where(s["risk_level"] >= 2, "hazard", "no hazard")
    behaviour = s.groupby(["vessel_category", "conditions"]).agg(
        speed=("Sog", "median"), course_change=("course_change", "mean"),
        reports=("Sog", "size"), vessels=("MMSI", "nunique")).reset_index()

    density = h.assign(lat=h["Latitude"].round(2), lon=h["Longitude"].round(2)) \
               .groupby(["lat", "lon"]).size().rename("reports").reset_index()
    return {"hourly": hourly, "daily": daily, "behaviour": behaviour, "density": density}


# ---------------------------------------------------------------- station weather (History map)
def _first_per_hour(df):
    """Keep one reading per station and hour: the earliest one (normally HH:00)."""
    df = df.dropna(subset=["station_id", "timestamp"])
    df = df.assign(hour=df["timestamp"].dt.floor("h"))
    return df.sort_values("timestamp").drop_duplicates(["station_id", "hour"])


def _read_weather_file(path):
    fs = fsspec.filesystem("webhdfs", host=HDFS_HOST, port=HDFS_WEB_PORT, user="root", skip_instance_cache=True)
    with fs.open(path, "rb") as f:
        return _first_per_hour(pq.read_table(f, columns=WX_FILE_COLS).to_pandas())


@st.cache_resource(show_spinner="Loading station weather from HDFS (first time only)...")
def get_station_weather():
    """Hourly weather of every station: station_id, hour, timestamp of the reading, latitude, longitude
    and the WX_VARS columns. None if curated/weather is empty. Restart the dashboard to reload."""
    if LOCAL_WEATHER_PATH:
        parts = [_first_per_hour(ds.dataset(LOCAL_WEATHER_PATH, format="parquet", partitioning="hive")
                                 .to_table(columns=WX_FILE_COLS).to_pandas())]
    else:
        fs = fsspec.filesystem("webhdfs", host=HDFS_HOST, port=HDFS_WEB_PORT, user="root")
        files = [f for f in fs.find(WEATHER_PATH) if f.endswith(".parquet")]
        if not files:
            return None
        with ThreadPoolExecutor(max_workers=8) as pool:
            parts = list(pool.map(_read_weather_file, files))
    df = _first_per_hour(pd.concat(parts, ignore_index=True))
    num = ["latitude", "longitude", *WX_VARS]
    df[num] = df[num].astype("float32")
    for c in ("timestamp", "hour"):
        df[c] = pd.to_datetime(df[c]).astype("datetime64[ns]")
    return df.sort_values(["hour", "station_id"]).reset_index(drop=True)


def get_wx_hours():
    """Every hour with station weather and its 90th-percentile wave height (to open on the stormiest hour)."""
    df = get_station_weather()
    if df is None:
        return None
    return df.groupby("hour")["wave_height"].quantile(0.9).rename("p90").reset_index()


def get_wx_snapshot(hour):
    """One reading of every station in the given hour."""
    df = get_station_weather()
    return df[df["hour"] == hour]


@st.cache_data
def get_weather_ranges():
    """Colour range per variable, the same for every hour so that colours can be compared over time."""
    df = get_station_weather()
    out = {}
    for v in WX_VARS:
        if v in WX_FIXED_RANGE:
            out[v] = WX_FIXED_RANGE[v]
            continue
        lo, hi = (float(x) for x in df[v].quantile([0.02, 0.98]))
        out[v] = (lo, hi) if hi > lo else (lo - 1, hi + 1)
    return out
