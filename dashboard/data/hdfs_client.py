"""Archive data: enriched Parquet written by enrich.py, read from HDFS through WebHDFS.
Used by the Replay and History views. Loaded once and kept in memory."""
import os
import shutil
import tempfile

import fsspec
import numpy as np
import pandas as pd
import pyarrow.dataset as ds
import streamlit as st

from config import COLUMNS, ENRICHED_PATH, HDFS_HOST, HDFS_WEB_PORT, LOCAL_DATA_PATH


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
    To be replaced by queries on the Hive tables once they exist."""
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
