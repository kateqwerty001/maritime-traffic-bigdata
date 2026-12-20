"""Live data: HBase tables written by streaming_pipeline.py (see spark/jobs/streaming/hbase_sink.py).
Read on every Live refresh (every 10 s); nothing is cached."""
import json

import pandas as pd

from config import COLUMNS, HBASE_HOST, LATEST_TABLE, NUMERIC, POSITIONS_TABLE, PRED_FIELDS


def _connect():
    import happybase
    return happybase.Connection(HBASE_HOST, timeout=10_000)


def _to_frame(records):
    """HBase stores everything as strings: cast types and drop unusable rows."""
    df = pd.DataFrame(records).reindex(columns=COLUMNS + list(PRED_FIELDS.values()))
    df["pred_score"] = pd.to_numeric(df["pred_score"], errors="coerce")
    df["pred_threshold"] = pd.to_numeric(df["pred_threshold"], errors="coerce")
    df["pred_time"] = pd.to_datetime(df["pred_time"], errors="coerce", format="mixed")
    for c in NUMERIC:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df["time_utc"] = pd.to_datetime(df["time_utc"], errors="coerce", format="mixed")
    df["ShipName"] = df["ShipName"].fillna(df["MMSI"])
    df["vessel_category"] = df["vessel_category"].fillna("unknown")
    df["risk_status"] = df["risk_status"].fillna("no_data")
    keep = df["time_utc"].notna() & df["Latitude"].notna() & df["Longitude"].notna() & (df["is_vessel"] != "false")
    return df[keep].drop(columns=["is_vessel", "has_position"])


def _record(cells):
    """Latest report (e:json) plus, if the vessel has one, its latest manoeuvre prediction (p:json)."""
    rec = json.loads(cells[b"e:json"])
    if b"p:json" in cells:
        p = json.loads(cells[b"p:json"])
        rec.update({ours: p.get(theirs) for theirs, ours in PRED_FIELDS.items()})
    return rec


def get_live_snapshot():
    """Latest known position of every vessel, with its latest manoeuvre prediction where there is one.
    None if the streaming job has not created the table yet."""
    conn = _connect()
    try:
        if LATEST_TABLE.encode() not in conn.tables():
            return None
        return _to_frame([_record(v) for _, v in conn.table(LATEST_TABLE).scan() if b"e:json" in v])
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
    return df[df["time_utc"] > df["time_utc"].max() - pd.Timedelta(hours=hours)]
