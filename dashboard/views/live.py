"""Live: what is at sea right now. Reads HBase and redraws itself every 10 seconds."""
import pandas as pd
import streamlit as st

from components.layout import render
from data import hbase_client

STALE_AFTER_S = 7 * 60  # no new message for this long -> "NO NEW DATA"


@st.fragment(run_every="10s")  # only this part of the page reruns
def show(vessel_types):
    try:
        snap = hbase_client.get_live_snapshot()
    except Exception as e:
        st.error(f"Cannot reach HBase: {type(e).__name__}: {e}")
        return
    if snap is None or snap.empty:
        st.markdown('<div class="calm">Waiting for live data<br><small>Start NiFi and streaming_pipeline.py — '
                    'vessels appear here automatically</small></div>', unsafe_allow_html=True)
        return
    now = pd.Timestamp.now("UTC").tz_localize(None)
    age = (now - snap["time_utc"].max()).total_seconds()

    def controls():
        if age < STALE_AFTER_S:
            badge = f'<div class="live"><span class="dot"></span>LIVE · {now:%H:%M:%S} UTC</div>'
            note = f"last AIS message {max(age, 0):.0f} s ago"
        else:
            badge = '<div class="live stale"><span class="dot"></span>NO NEW DATA</div>'
            note = f"nothing for {age / 60:.0f} min — check NiFi and the streaming job"
        st.markdown(f'{badge}<div class="note">{note}</div>', unsafe_allow_html=True)
        st.select_slider("Vessels heard in the last", [15, 30, 60, 180], value=60,
                         format_func=lambda m: f"{m} min", key="live_window")

    window = st.session_state.get("live_window", 60)
    render(snap[snap["time_utc"] > now - pd.Timedelta(minutes=window)], "live", hbase_client.get_live_track,
           controls, vessel_types, messages=True)
