"""The satellite map of vessels used by Live and Replay: points by risk status, the selected vessel
and its track. Clicking a point selects the vessel."""
import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from theme import (ALERTING, DEEP, DRAW_ORDER, NAVY, PICK, PLOT, REPORT, STATUS, TEAL, TRACK, fmt, mapbox)


def _track_trace(track):
    """Thin gold path with a yellow dot at every report; broken where reports are more than 30 min apart."""
    path = track.dropna(subset=["Latitude", "Longitude"]).sort_values("time_utc")[["time_utc", "Latitude", "Longitude"]]
    gaps = path["time_utc"].diff() > pd.Timedelta(minutes=30)
    if gaps.any():
        breaks = path[gaps].assign(Latitude=np.nan, Longitude=np.nan)  # NaN row = gap in the line
        breaks["time_utc"] -= pd.Timedelta(microseconds=1)
        path = pd.concat([path, breaks]).sort_values("time_utc")
    return go.Scattermapbox(lat=path["Latitude"], lon=path["Longitude"], mode="lines+markers",
                            line=dict(width=1.5, color=TRACK), marker=dict(size=6, color=REPORT),
                            hoverinfo="skip", showlegend=False)


def vessel_map(m, key, track=None):
    fig = go.Figure()
    if track is not None and len(track) > 1:  # under the dots
        fig.add_trace(_track_trace(track))
    big = m["risk_status"].isin(ALERTING)
    fig.add_trace(go.Scattermapbox(lat=m["Latitude"], lon=m["Longitude"], mode="markers",  # white rim
                                   marker=dict(size=np.where(big, 11, 8), color="rgba(255,255,255,0.95)"),
                                   hoverinfo="skip", showlegend=False))
    for s in DRAW_ORDER:
        d = m[m["risk_status"] == s]
        if d.empty:
            continue
        label, colour = STATUS[s]
        info = np.column_stack([
            d["ShipName"].astype(str), d["vessel_category"].astype(str), np.full(len(d), label),
            d["Sog"].map(lambda v: fmt(v, "kn")), d["wave_height"].map(lambda v: fmt(v, "m")),
            d["time_utc"].dt.strftime("%H:%M"), d["MMSI"].astype(str),  # [6] = MMSI, read on click
        ])
        fig.add_trace(go.Scattermapbox(
            lat=d["Latitude"], lon=d["Longitude"], mode="markers", name=label, customdata=info,
            marker=dict(size=9 if s in ALERTING else 6, color=colour),
            selected=dict(marker=dict(size=19, color=PICK, opacity=1)), unselected=dict(marker=dict(opacity=1)),
            hovertemplate="<b>%{customdata[0]}</b><br>%{customdata[2]} · %{customdata[1]}"
                          "<br>Speed %{customdata[3]} · Waves %{customdata[4]}"
                          "<br>Last seen %{customdata[5]} UTC<extra></extra>"))
    chosen = m[m["MMSI"].astype(str) == str(st.session_state.get(f"{key}_vessel"))]
    if len(chosen):  # the vessel open in the card: big black dot with a thin white rim, drawn on top
        for size, colour in ((23, "#ffffff"), (19, PICK)):
            fig.add_trace(go.Scattermapbox(lat=chosen["Latitude"], lon=chosen["Longitude"], mode="markers",
                                           marker=dict(size=size, color=colour), hoverinfo="skip", showlegend=False))
    fig.update_layout(
        mapbox=mapbox(), autosize=True, margin=dict(l=0, r=0, t=0, b=0), paper_bgcolor="rgba(0,0,0,0)",
        uirevision=key,
        legend=dict(orientation="h", x=0.01, y=0.99, bgcolor="rgba(225,230,229,0.92)", bordercolor=DEEP,
                    borderwidth=1, font=dict(color=NAVY, size=10)),
        hoverlabel=dict(bgcolor=NAVY, bordercolor=TEAL, font=dict(color="#ffffff", size=10)),
    )
    st.plotly_chart(fig, use_container_width=True, config={**PLOT, "responsive": True}, key=f"{key}_map",
                    on_select=lambda: _pick_from_map(key), selection_mode="points")


def _pick_from_map(key):
    """Clicked point -> remember its MMSI; the vessel card picks it up on the rerun."""
    event = st.session_state.get(f"{key}_map") or {}
    points = (event.get("selection") or {}).get("points") or []
    for p in points:
        cd = p.get("customdata")
        if isinstance(cd, list) and len(cd) > 6:
            st.session_state[f"{key}_picked"] = cd[6]
            return
