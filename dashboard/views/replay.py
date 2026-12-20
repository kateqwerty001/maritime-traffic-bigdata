"""Replay: the sea at any moment of the archive. Reads Hive (enriched_positions over HDFS enriched), nothing else."""
from datetime import time, timedelta

import pandas as pd
import streamlit as st

from components.layout import render
from data import hive_client


def show(info, vessel_types):
    """info: hive_client.get_archive_info(), or None if Hive did not answer or the archive is empty."""
    if info is None:
        st.info("No archive in Hive. Run enrich.py, hive/external_tables.sql and hive/batch_views.sql "
                "(Spark Thrift Server must be running).")
        return
    if "day" not in st.session_state:
        st.session_state.day = info["start"].date()
        st.session_state.clock = info["start"].time()

    def controls():
        st.date_input("Date", min_value=info["first"].date(), max_value=info["last"].date(), key="day")
        st.slider("Time (UTC)", min_value=time(0, 0), max_value=time(23, 50), step=timedelta(minutes=10),
                  format="HH:mm", key="clock")
        st.select_slider("Vessels heard in the last", [10, 30, 60], value=30,
                         format_func=lambda m: f"{m} min", key="replay_window")

    t = pd.Timestamp.combine(st.session_state.day, st.session_state.clock)
    window = st.session_state.get("replay_window", 30)
    render(hive_client.get_snapshot(t, window), "replay", lambda mmsi: hive_client.get_track(mmsi, t, hours=6),
           controls, vessel_types, alerts=False)
