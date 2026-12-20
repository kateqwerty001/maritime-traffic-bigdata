"""Three-column screen shared by Live and Replay."""
import streamlit as st

from components.cards import alert_feed, kpis, message_feed, vessel_card
from components.vessel_map import vessel_map
from theme import fmt


def render(snap, key, get_track, controls, vessel_types, messages=False, alerts=True):
    """Left: view controls, vessel-type filter, KPIs. Centre: full-height map.
    Right: selected vessel, latest messages (Live only), alerts (Live only: alerts=False hides them).

    snap: one row per vessel; get_track(mmsi) -> its recent reports; controls(): draws the view's own inputs."""
    left, centre, right = st.columns([1.35, 3.0, 1.7], gap="small")
    with left, st.container(key=f"side_{key}"):
        controls()
        options = sorted(set(vessel_types) | set(snap["vessel_category"].dropna()))
        types = st.pills("Vessel type", options, selection_mode="multi", key=f"{key}_types",
                         format_func=lambda c: c.replace("_", " ").capitalize())
        if types:  # nothing selected = all types
            snap = snap[snap["vessel_category"].isin(types)]
        counts = snap["risk_status"].value_counts()
        kpis([("Vessels", f"{len(snap):,}", "blue"),
              ("In hazard", int(counts.get("in_hazard", 0)), "in_hazard"),
              ("Approaching", int(counts.get("approaching_hazard", 0)), "approaching_hazard"),
              ("Leaving", int(counts.get("leaving_hazard", 0)), "leaving_hazard"),
              ("Watch", int(counts.get("watch", 0)), "watch"),
              ("Max wave", fmt(snap["wave_height"].max(), "m"), "indigo")])
    with right, st.container(key=f"feed_{key}"):  # filled before the map: the map needs the chosen vessel's track
        track = vessel_card(snap, key, get_track)
        if messages:
            message_feed(snap, key)
        if alerts:
            alert_feed(snap, key)
    with centre, st.container(key=f"map_{key}"):
        if snap.empty:
            st.info("No vessels match this moment and these filters.")
        else:
            vessel_map(snap, key, track)
