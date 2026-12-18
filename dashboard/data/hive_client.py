"""Serving layer for the History view: the batch views of hive/batch_views.sql, queried through the Spark Thrift
Server (HiveServer2 protocol). The functions return the same frames as their hdfs_client counterparts, which
remain the fallback when Hive is not reachable."""
import socket

import pandas as pd
import streamlit as st
from pyhive import hive

from config import HIVE_DB, HIVE_HOST, HIVE_PORT, WX_FIXED_RANGE, WX_VARS

TTL = "10m"  # rebuilt batch views reach the dashboard within this time, no restart needed


def _query(sql, params=None):
    """Run one query and return the result as a DataFrame (column names without the table prefix)."""
    conn = hive.connect(host=HIVE_HOST, port=HIVE_PORT, username="dashboard", database=HIVE_DB)
    try:
        cur = conn.cursor(arraysize=10_000)
        cur.execute(sql, params)
        cols = [d[0].split(".")[-1] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        conn.close()


def _numeric(df, cols):
    df[cols] = df[cols].apply(pd.to_numeric, errors="coerce")
    return df


@st.cache_data(ttl=30, show_spinner=False)
def ready():
    """True if the Thrift Server answers and the batch views exist."""
    try:
        socket.create_connection((HIVE_HOST, HIVE_PORT), timeout=2).close()
        _query("SELECT 1 FROM daily_risk_status LIMIT 1")
        return True
    except Exception:
        return False


@st.cache_data(ttl=TTL, show_spinner=False)
def get_months():
    """Months present in the batch views, newest first, as 'YYYY-MM'."""
    return _query("SELECT DISTINCT month FROM daily_risk_status ORDER BY month DESC")["month"].tolist()


@st.cache_data(ttl=TTL, show_spinner="Querying Hive...")
def get_history(month=None):
    """All History aggregates; month='YYYY-MM' limits them to that month, None = whole archive."""
    where, p = ("WHERE month = %(m)s", {"m": month}) if month else ("", None)
    daily = _query(f"SELECT day, risk_status, vessels FROM daily_risk_status {where} "
                   "ORDER BY day, risk_status", p)
    daily["day"] = pd.to_datetime(daily["day"])
    # vessels in every clock hour, averaged over the days by hour of day
    hourly = _numeric(_query(f"SELECT hour_of_day AS hour, AVG(vessels) AS vessels FROM hourly_traffic {where} "
                             "GROUP BY hour_of_day ORDER BY hour_of_day", p), ["vessels"])
    # medians and distinct vessels cannot be combined across months: the whole archive has its own 'all' rows
    behaviour = _numeric(_query("SELECT vessel_category, conditions, speed, course_change, reports, vessels "
                                "FROM behaviour_by_type WHERE month = %(k)s ORDER BY vessel_category, conditions",
                                {"k": month or "all"}), ["speed", "course_change"])
    density = _numeric(_query(f"SELECT lat, lon, SUM(reports) AS reports FROM traffic_density {where} "
                              "GROUP BY lat, lon", p), ["lat", "lon"])
    return {"hourly": hourly, "daily": daily, "behaviour": behaviour, "density": density}


# ---------------------------------------------------------------- station weather (History map)
@st.cache_data(ttl=TTL, show_spinner=False)
def get_wx_hours():
    """Every hour with station weather and its 90th-percentile wave height (to open on the stormiest hour)."""
    df = _query("SELECT hour, percentile(wave_height, 0.9) AS p90 FROM station_weather_hourly "
                "GROUP BY hour ORDER BY hour")
    df["hour"] = pd.to_datetime(df["hour"])
    return _numeric(df, ["p90"])


@st.cache_data(ttl=TTL, show_spinner=False)
def get_wx_snapshot(hour):
    """One reading of every station in the given hour: station_id, timestamp, latitude, longitude, WX_VARS."""
    df = _query(f"SELECT station_id, reading_time AS timestamp, latitude, longitude, {', '.join(WX_VARS)} "
                "FROM station_weather_hourly WHERE hour = CAST(%(h)s AS TIMESTAMP)",
                {"h": pd.Timestamp(hour).strftime("%Y-%m-%d %H:%M:%S")})
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    return _numeric(df, ["latitude", "longitude", *WX_VARS])


@st.cache_data(ttl=TTL, show_spinner=False)
def get_weather_ranges():
    """Colour range per variable, the same for every hour so that colours can be compared over time."""
    free = [v for v in WX_VARS if v not in WX_FIXED_RANGE]
    q = _query("SELECT " + ", ".join(f"percentile({v}, 0.02) AS {v}_lo, percentile({v}, 0.98) AS {v}_hi"
                                     for v in free) + " FROM station_weather_hourly").iloc[0]
    out = {}
    for v in WX_VARS:
        if v in WX_FIXED_RANGE:
            out[v] = WX_FIXED_RANGE[v]
            continue
        lo, hi = float(q[f"{v}_lo"]), float(q[f"{v}_hi"])
        out[v] = (lo, hi) if hi > lo else (lo - 1, hi + 1)
    return out
