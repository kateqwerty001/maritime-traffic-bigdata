"""History: traffic and vessel behaviour over the archive, inside vs. outside hazard conditions."""
from datetime import time

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from config import WX_VARS
from data import hdfs_client, hive_client
from theme import DEEP, DRAW_ORDER, GRAY, NAVY, PLOT, STATIC, STATUS, TEAL, frozen, mapbox, style_chart

MIN_REPORTS = 30  # behaviour groups with fewer reports are hidden
CHART_H = 240     # top row chart height, px
BOTTOM_H = 340    # bottom row (behaviour by type + density map), px
WX_MAP_H = 440    # station weather map, px
WX_SCALES = {     # colour scale kind (config.WX_VARS) -> Plotly colour scale
    "seq": [[0, "#e6f4f6"], [0.3, TEAL], [0.6, "#e9c46a"], [0.8, "#e8893a"], [1, "#d1495b"]],
    "cyc": "Twilight",    # directions: 0° and 360° get the same colour
    "temp": "RdYlBu_r",
}


def show(positions):
    # batch views in Hive (serving layer); if Hive is down, the same figures are computed from the HDFS archive
    src = hive_client if hive_client.ready() else hdfs_client
    if src is hdfs_client:
        if positions is None:
            st.info("No history yet. Run enrich.py, hive/external_tables.sql and hive/batch_views.sql.")
            return
        st.caption("Hive is not reachable: figures are computed from the HDFS archive.")
    with st.columns([1, 2.5])[0]:
        month = st.selectbox("Month", [None] + src.get_months(), key="hist_month",
                             format_func=lambda m: "All months" if m is None else pd.Timestamp(m + "-01").strftime("%B %Y"))
    h = src.get_history(month)
    if h["daily"].empty:
        st.info("No reports in this month.")
        return
    with st.container(key="hist"):
        top = st.columns([3, 2])
        with top[0]:
            _risk_by_day(h["daily"])
        with top[1]:
            _traffic_by_hour(h["hourly"])
        bottom = st.columns(3)
        _behaviour(h["behaviour"], bottom[:2])
        with bottom[2]:
            _density(h["density"])
        _station_weather(month, src)

def _risk_by_day(daily):
    daily = daily.assign(status=daily["risk_status"].map(lambda s: STATUS[s][0]))
    fig = px.bar(daily, x="day", y="vessels", color="status", barmode="stack",
                 color_discrete_map={l: c for l, c in STATUS.values()},
                 category_orders={"status": [STATUS[s][0] for s in reversed(DRAW_ORDER)]},
                 labels={"day": "", "vessels": "Unique vessels"}, title="Vessels by risk status, per day")
    fig.update_xaxes(tickformat="%d %b", dtick="D1" if daily["day"].nunique() <= 31 else None)
    st.plotly_chart(frozen(style_chart(fig, CHART_H)), use_container_width=True, config=STATIC)


def _traffic_by_hour(hourly):
    fig = px.bar(hourly, x="hour", y="vessels", title="Traffic by hour of day (UTC)",
                 labels={"hour": "Hour", "vessels": "Average unique vessels"})
    fig.update_traces(marker=dict(color=DEEP, line=dict(width=0)), opacity=0.9)
    st.plotly_chart(frozen(style_chart(fig, CHART_H)), use_container_width=True, config=STATIC)


def _behaviour(beh, cols):
    beh = beh[beh["reports"] >= MIN_REPORTS]
    colours = {"hazard": STATUS["in_hazard"][1], "no hazard": TEAL}
    for col, (x, title, axis) in zip(cols, (("speed", "Median speed by vessel type", "Speed (kn)"),
                           ("course_change", "Average course change by vessel type", "Degrees between reports"))):
        fig = px.bar(beh, x=x, y="vessel_category", color="conditions", barmode="group", orientation="h",
                     color_discrete_map=colours, hover_data=["vessels", "reports"], title=title,
                     labels={x: axis, "vessel_category": ""})
        fig = style_chart(fig, BOTTOM_H)
        fig.update_layout(legend=dict(y=1.0, yanchor="bottom", x=1, xanchor="right"),
                          bargap=0.2, margin=dict(t=56, b=6))
        fig.update_yaxes(tickfont=dict(size=8), dtick=1)
        col.plotly_chart(frozen(fig), use_container_width=True, config=STATIC)


def _density(d):
    fig = go.Figure(go.Densitymapbox(
        lat=d["lat"], lon=d["lon"], z=np.log1p(d["reports"]), radius=5, hoverinfo="skip", showscale=False,
        colorscale=[[0, "rgba(111,179,193,0)"], [0.3, "rgba(111,179,193,0.6)"], [0.6, TEAL], [0.85, "#e9c46a"],
                    [1, "#d1495b"]]))
    box = mapbox()
    box["zoom"] -= 1.0
    fig.update_layout(mapbox=box, height=BOTTOM_H - 20, margin=dict(l=14, r=14, t=30, b=6), paper_bgcolor="rgba(0,0,0,0)",
                      dragmode=False, title=dict(text="Traffic density", font=dict(size=12), x=0.01))
    st.plotly_chart(fig, use_container_width=True, config=STATIC)


def _station_weather(month, src):
    """Map of all weather stations at one hour, coloured by the chosen variable."""
    wx_hours = src.get_wx_hours()
    if wx_hours is None or wx_hours.empty:
        st.info("No station weather yet. Run curate.py and hive/batch_views.sql.")
        return
    if month:
        wx_hours = wx_hours[wx_hours["hour"].dt.strftime("%Y-%m") == month]
    if wx_hours.empty:
        st.info("No station weather in this month.")
        return
    hours = wx_hours["hour"]
    days = sorted(hours.dt.date.unique())

    if st.session_state.get("wx_month", "unset") != month or st.session_state.get("wx_day") not in days:
        start = _stormiest_hour(wx_hours)
        st.session_state.update(wx_month=month, wx_day=start.date(), wx_hour=start.hour)

    ctrl, view = st.columns([1, 3.2])
    with ctrl:
        var = st.selectbox("Show", list(WX_VARS), format_func=lambda v: WX_VARS[v][0], key="wx_var")
        day = st.selectbox("Day", days, format_func=lambda d: d.strftime("%a %d %b %Y"), key="wx_day")
        opts = sorted(hours[hours.dt.date == day].dt.hour.unique().tolist())
        if st.session_state.get("wx_hour") not in opts:
            st.session_state.wx_hour = opts[0]
        if len(opts) > 1:
            hour = st.select_slider("Time (UTC)", opts, format_func=lambda x: f"{x:02d}:00", key="wx_hour")
        else:
            hour = opts[0]
            st.caption(f"Only {hour:02d}:00 UTC has data on this day.")
        t = pd.Timestamp.combine(day, time(hour))
        snap = src.get_wx_snapshot(t)
        label, unit, _ = WX_VARS[var]
        vals = snap[var].dropna()
        if len(vals):
            st.caption(f"{len(vals)} of {len(snap)} stations have a value · min {vals.min():.1f} · "
                       f"median {vals.median():.1f} · max {vals.max():.1f} {unit}")
    with view:
        _station_map(snap, var, t, src.get_weather_ranges()[var])


def _stormiest_hour(wx_hours):
    """Hour with the highest 90th-percentile wave height (the latest one if no waves)."""
    p90 = wx_hours.set_index("hour")["p90"]
    return p90.idxmax() if p90.notna().any() else wx_hours["hour"].max()


def _station_map(snap, var, t, rng):
    label, unit, kind = WX_VARS[var]
    has, empty = snap[snap[var].notna()], snap[snap[var].isna()]
    digits = 0 if kind == "cyc" else 2
    fig = go.Figure()
    if len(empty):
        fig.add_trace(go.Scattermapbox(lat=empty["latitude"], lon=empty["longitude"], mode="markers",
                                       marker=dict(size=5, color=GRAY), name="No value",
                                       text=empty["station_id"], hovertemplate="%{text}<br>no value<extra></extra>"))
    fig.add_trace(go.Scattermapbox(
        lat=has["latitude"], lon=has["longitude"], mode="markers", marker=dict(size=10, color="rgba(255,255,255,0.9)"),
        hoverinfo="skip", showlegend=False))
    fig.add_trace(go.Scattermapbox(
        lat=has["latitude"], lon=has["longitude"], mode="markers", showlegend=False,
        customdata=np.column_stack([has["station_id"], has[var].round(digits), has["timestamp"].dt.strftime("%H:%M")]),
        marker=dict(size=8, color=has[var], colorscale=WX_SCALES[kind], cmin=rng[0], cmax=rng[1],
                    colorbar=dict(title=dict(text=unit, font=dict(size=10, color=NAVY)), thickness=10, len=0.85,
                                  x=0.99, xanchor="right", bgcolor="rgba(225,230,229,0.85)",
                                  tickfont=dict(size=9, color=NAVY))),
        hovertemplate=f"<b>%{{customdata[0]}}</b><br>{label}: %{{customdata[1]}} {unit}"
                      "<br>reading at %{customdata[2]} UTC<extra></extra>"))
    fig.update_layout(
        mapbox=mapbox(), height=WX_MAP_H, margin=dict(l=14, r=14, t=30, b=6), paper_bgcolor="rgba(0,0,0,0)",
        uirevision="wx_map", 
        title=dict(text=f"{label} at weather stations · {t:%d %b %Y %H:%M} UTC", font=dict(size=12), x=0.01),
        legend=dict(x=0.01, y=0.99, bgcolor="rgba(225,230,229,0.92)", font=dict(color=NAVY, size=10)),
        hoverlabel=dict(bgcolor=NAVY, bordercolor=TEAL, font=dict(color="#ffffff", size=10)))
    st.plotly_chart(fig, use_container_width=True, config=PLOT, key="wx_map")
