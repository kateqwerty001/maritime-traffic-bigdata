"""Serving layer of the batch side, queried through the Spark Thrift Server (HiveServer2 protocol): the only source
of the Replay and History views (Live reads HBase). Replay reads the external table enriched_positions
(hive/external_tables.sql), History the batch views (hive/batch_views.sql). There is no other source: if Hive
does not answer, these views say so."""
import socket

import pandas as pd
import streamlit as st
from pyhive import hive

from config import COLUMNS, HIVE_DB, HIVE_HOST, HIVE_PORT, NUMERIC, WX_FIXED_RANGE, WX_VARS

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


# ---------------------------------------------------------------- archive positions (Replay, header)
SNAP_COLS = [c for c in COLUMNS if c not in ("is_vessel", "has_position")]
ALERTING_SQL = "('in_hazard', 'approaching_hazard')"


def _ts(t):
    return pd.Timestamp(t).strftime("%Y-%m-%d %H:%M:%S.%f")


def _positions(df):
    """Column names as in config.COLUMNS, types as the views expect."""
    names = {c.lower(): c for c in SNAP_COLS}
    df = df.rename(columns=lambda c: names.get(c.lower(), c))
    df["time_utc"] = pd.to_datetime(df["time_utc"]).astype("datetime64[ns]")
    df = _numeric(df, [c for c in NUMERIC if c in df.columns])
    if "ShipName" in df.columns:
        df["ShipName"] = df["ShipName"].fillna(df["MMSI"])
    if "vessel_category" in df.columns:
        df["vessel_category"] = df["vessel_category"].fillna("unknown")
    return df


def _between(t, minutes):
    """WHERE part for reports in (t - minutes, t], with partition pruning on dt (the event date)."""
    lo, hi = pd.Timestamp(t) - pd.Timedelta(minutes=minutes), pd.Timestamp(t)
    return ("dt BETWEEN CAST(%(dlo)s AS DATE) AND CAST(%(dhi)s AS DATE) AND is_vessel AND has_position "
            "AND time_utc > CAST(%(lo)s AS TIMESTAMP) AND time_utc <= CAST(%(hi)s AS TIMESTAMP)",
            {"dlo": lo.strftime("%Y-%m-%d"), "dhi": hi.strftime("%Y-%m-%d"), "lo": _ts(lo), "hi": _ts(hi)})


@st.cache_data(ttl=TTL, show_spinner="Querying Hive...")
def get_archive_info():
    """First and last report, vessel types, and the hour with most vessels in or approaching a hazard
    (where Replay opens). None if the archive is empty."""
    r = _query("SELECT min(time_utc) AS lo, max(time_utc) AS hi FROM positions_clean").iloc[0]
    if r["lo"] is None:
        return None
    types = _query("SELECT DISTINCT vessel_category FROM positions_clean WHERE vessel_category IS NOT NULL "
                   "ORDER BY vessel_category")["vessel_category"].tolist()
    busy = _query("SELECT date_trunc('HOUR', time_utc) AS h, COUNT(*) AS n FROM positions_clean "
                  f"WHERE risk_status IN {ALERTING_SQL} GROUP BY 1 ORDER BY n DESC LIMIT 1")
    hi = pd.Timestamp(r["hi"])
    return {"first": pd.Timestamp(r["lo"]), "last": hi, "vessel_types": types,
            "start": pd.Timestamp(busy["h"].iloc[0]) if len(busy) else hi.floor("h")}


@st.cache_data(ttl=TTL, show_spinner="Querying Hive...")
def get_snapshot(t, window_min):
    """Latest report of every vessel heard from in (t - window, t]."""
    where, p = _between(t, window_min)
    df = _query(f"SELECT {', '.join(SNAP_COLS)} FROM ("
                f"SELECT {', '.join(SNAP_COLS)}, ROW_NUMBER() OVER (PARTITION BY MMSI ORDER BY time_utc DESC) AS rn "
                f"FROM enriched_positions WHERE {where}) t WHERE rn = 1", p)
    return _positions(df)


@st.cache_data(ttl=TTL, show_spinner=False)
def get_track(mmsi, t, hours):
    """Reports of one vessel in the `hours` before t, oldest first."""
    where, p = _between(t, hours * 60)
    df = _query(f"SELECT time_utc, Latitude, Longitude, Sog, Cog FROM enriched_positions "
                f"WHERE {where} AND MMSI = %(m)s ORDER BY time_utc", {**p, "m": str(mmsi)})
    return _positions(df).drop_duplicates("time_utc")


# ---------------------------------------------------------------- History batch views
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
