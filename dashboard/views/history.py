"""History: traffic and vessel behaviour over the archive, inside vs. outside hazard conditions."""
import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from data import hdfs_client
from theme import DEEP, DRAW_ORDER, STATIC, STATUS, TEAL, frozen, mapbox, style_chart

MIN_REPORTS = 30  # behaviour groups with fewer reports are hidden
CHART_H = 240     # top row chart height, px
BOTTOM_H = 340    # bottom row (behaviour by type + density map), px


def show(positions):
    if positions is None:
        st.info("No enriched data yet. Run enrich.py, then `docker restart dashboard`.")
        return
    with st.columns([1, 2.5])[0]:
        month = st.selectbox("Month", [None] + hdfs_client.get_months(), key="hist_month",
                             format_func=lambda m: "All months" if m is None else pd.Timestamp(m + "-01").strftime("%B %Y"))
    h = hdfs_client.get_history(month)
    if h["daily"].empty:
        st.info("No reports in this month.")
        return
    with st.container(key="hist"):  # compact 2-row grid instead of full-width charts
        top = st.columns([3, 2])
        with top[0]:
            _risk_by_day(h["daily"])
        with top[1]:
            _traffic_by_hour(h["hourly"])
        bottom = st.columns(3)
        _behaviour(h["behaviour"], bottom[:2])
        with bottom[2]:
            _density(h["density"])
    st.caption("Behaviour: moving vessels with weather data. Hazard = risk level 2 or higher. "
               f"Groups with fewer than {MIN_REPORTS} reports are hidden.")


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
        fig.update_layout(legend=dict(y=1.0, yanchor="bottom", x=1, xanchor="right"),  # legend top-right
                          bargap=0.2, margin=dict(t=56, b=6))
        fig.update_yaxes(tickfont=dict(size=8), dtick=1)  # label every vessel type
        col.plotly_chart(frozen(fig), use_container_width=True, config=STATIC)


def _density(d):
    fig = go.Figure(go.Densitymapbox(
        lat=d["lat"], lon=d["lon"], z=np.log1p(d["reports"]), radius=5, hoverinfo="skip", showscale=False,
        colorscale=[[0, "rgba(111,179,193,0)"], [0.3, "rgba(111,179,193,0.6)"], [0.6, TEAL], [0.85, "#e9c46a"],
                    [1, "#d1495b"]]))
    box = mapbox()
    box["zoom"] -= 1.0  # narrower column: zoom out to keep the whole Channel in view
    fig.update_layout(mapbox=box, height=BOTTOM_H - 20, margin=dict(l=14, r=14, t=30, b=6), paper_bgcolor="rgba(0,0,0,0)",
                      dragmode=False, title=dict(text="Traffic density", font=dict(size=12), x=0.01))
    st.plotly_chart(fig, use_container_width=True, config=STATIC)
