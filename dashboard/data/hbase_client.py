"""Live data: HBase tables written by streaming_pipeline.py (see spark/jobs/streaming/hbase_sink.py).
Read on every Live refresh (every 10 s); nothing is cached."""
import json

import pandas as pd

from config import COLUMNS, HBASE_HOST, LATEST_TABLE, NUMERIC, POSITIONS_TABLE


def _connect():
    import happybase
    return happybase.Connection(HBASE_HOST, timeout=10_000)


def _to_frame(records):
    """HBase stores everything as strings: cast types and drop unusable rows."""
    df = pd.DataFrame(records).reindex(columns=COLUMNS)
    for c in NUMERIC:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df["time_utc"] = pd.to_datetime(df["time_utc"], errors="coerce", format="mixed")
    df["ShipName"] = df["ShipName"].fillna(df["MMSI"])
    df["vessel_category"] = df["vessel_category"].fillna("unknown")
    df["risk_status"] = df["risk_status"].fillna("no_data")
    keep = df["time_utc"].notna() & df["Latitude"].notna() & df["Longitude"].notna() & (df["is_vessel"] != "false")
    return df[keep].drop(columns=["is_vessel", "has_position"])


def get_live_snapshot():
    """Latest known position of every vessel. None if the streaming job has not created the table yet."""
    conn = _connect()
    try:
        if LATEST_TABLE.encode() not in conn.tables():
            return None
        return _to_frame([json.loads(v[b"e:json"]) for _, v in conn.table(LATEST_TABLE).scan() if b"e:json" in v])
    finally:
        conn.close()


def get_live_track(mmsi, limit=500, hours=6):
    """Recent reports of one vessel (newest rows come first in HBase thanks to the reversed time in the key)."""
    conn = _connect()
    try:
        rows = conn.table(POSITIONS_TABLE).scan(row_prefix=f"{mmsi}#".encode(), limit=limit,
                                                columns=[b"e:time_utc", b"e:Sog", b"e:Latitude", b"e:Longitude"])
        df = pd.DataFrame([{k.decode()[2:]: x.decode() for k, x in v.items()} for _, v in rows]) \
               .reindex(columns=["time_utc", "Sog", "Latitude", "Longitude"])
    finally:
        conn.close()
    df["time_utc"] = pd.to_datetime(df["time_utc"], errors="coerce", format="mixed")
    for c in ("Sog", "Latitude", "Longitude"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df = df.sort_values("time_utc")
    return df[df["time_utc"] > df["time_utc"].max() - pd.Timedelta(hours=hours)]  # last few hours only
