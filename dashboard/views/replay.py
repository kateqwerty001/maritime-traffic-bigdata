"""Replay: the sea at any moment of the archive (enriched data in HDFS)."""
from datetime import time, timedelta

import pandas as pd
import streamlit as st

from components.layout import render
from data import hdfs_client
from theme import ALERTING


def show(positions, load_error, vessel_types):
    if positions is None:
        st.info(f"No enriched data yet. Run enrich.py, then `docker restart dashboard`.\n\n{load_error}")
        return
    t_min, t_max = positions["time_utc"].min(), positions["time_utc"].max()
    if "day" not in st.session_state:  # start at the hour with the most hazardous reports
        bad = positions[positions["risk_status"].isin(ALERTING)]
        start = bad["time_utc"].dt.floor("h").mode().iloc[0] if len(bad) else t_max.floor("h")
        st.session_state.day = start.date()
        st.session_state.clock = start.time()

    def controls():
        st.date_input("Date", min_value=t_min.date(), max_value=t_max.date(), key="day")
        st.slider("Time (UTC)", min_value=time(0, 0), max_value=time(23, 50), step=timedelta(minutes=10),
                  format="HH:mm", key="clock")
        st.select_slider("Vessels heard in the last", [10, 30, 60], value=30,
                         format_func=lambda m: f"{m} min", key="replay_window")

    t = pd.Timestamp.combine(st.session_state.day, st.session_state.clock)
    window = st.session_state.get("replay_window", 30)
    render(hdfs_client.get_snapshot(t, window), "replay", lambda mmsi: hdfs_client.get_track(mmsi, t, hours=6),
           controls, vessel_types)
