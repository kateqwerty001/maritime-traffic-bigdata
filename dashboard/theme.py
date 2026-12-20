"""Colours, map and chart styling, small formatting helpers. Shared by all views."""
import html
from pathlib import Path

import pandas as pd
import streamlit as st
import streamlit.components.v1 as st_components

# ---------------------------------------------------------------- risk status
STATUS = {  # risk_status -> (label, colour)
    "in_hazard": ("In hazard", "#d1495b"),
    "approaching_hazard": ("Approaching hazard", "#e8893a"),
    "leaving_hazard": ("Leaving hazard", "#6fb3c1"),
    "watch": ("Watch", "#e9c46a"),
    "clear": ("Clear", "#3f9e7d"),
    "no_data": ("No weather data", "#9ba6ad"),
}
DRAW_ORDER = ["no_data", "clear", "leaving_hazard", "watch", "approaching_hazard", "in_hazard"]  # hazards on top
ALERTING = ["in_hazard", "approaching_hazard"]
LEVEL_COLOURS = ["#3f9e7d", "#e9c46a", "#e8893a", "#d1495b"]  # risk level 0-3: low, moderate, high, extreme

# ---------------------------------------------------------------- palette
NAVY, DEEP, TEAL, LIGHT, GRAY = "#071b2c", "#1a425a", "#6fb3c1", "#e1e6e5", "#9ba6ad"
TRACK = "#f2c14e"  # gold: path of the selected vessel
REPORT = "#ffe600"  # bright yellow: each AIS position report on that path
PICK = "#000000"  # selected vessel: black, unlike any status colour
ACCENTS = {"blue": TEAL, "indigo": DEEP, **{s: c for s, (_, c) in STATUS.items()}}  # -> CSS classes .c-<key>

# ---------------------------------------------------------------- sizes
MSGS_HEIGHT = 400  # px: latest-messages box, room for three messages
ALERTS_HEIGHT = 420  # px: alert list box (scrolls)

# ---------------------------------------------------------------- map
CENTER, ZOOM = dict(lat=49.65, lon=-2.0), 6.7
ESRI = "https://server.arcgisonline.com/ArcGIS/rest/services"
SATELLITE = [
    dict(below="traces", sourcetype="raster", source=[f"{ESRI}/World_Imagery/MapServer/tile/{{z}}/{{y}}/{{x}}"],
         sourceattribution="Imagery © Esri, Maxar, Earthstar Geographics"),
    dict(below="traces", sourcetype="raster", opacity=0.85,
         source=[f"{ESRI}/Reference/World_Boundaries_and_Places/MapServer/tile/{{z}}/{{y}}/{{x}}"]),
]

# ---------------------------------------------------------------- plotly configs
PLOT = {"displayModeBar": False, "scrollZoom": True}  # interactive (vessel map)
STATIC = {"displayModeBar": False, "scrollZoom": False, "doubleClick": False, "showAxisDragHandles": False}

ASSETS = Path(__file__).parent / "assets"


def inject_assets():
    """Page CSS, per-status colour classes, and the script that keeps map zoom across redraws."""
    st.markdown("<style>" + (ASSETS / "style.css").read_text()
                + "".join(f".c-{k}{{--c:{v}}}" for k, v in ACCENTS.items()) + "</style>", unsafe_allow_html=True)
    with st.container(key="keep_view"):  # invisible helper iframe
        st_components.html("<script>" + (ASSETS / "keep_view.js").read_text() + "</script>", height=0)


def mapbox():
    return dict(style="white-bg", layers=SATELLITE, center=CENTER, zoom=ZOOM)


def style_chart(fig, height=480):
    fig.update_layout(
        template="plotly_white", height=height, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=NAVY, size=10), title_font=dict(size=12, color=NAVY),
        margin=dict(l=18, r=18, t=40, b=10),
        legend=dict(orientation="h", y=-0.2, yanchor="top", x=0, title_text="", font=dict(size=10)),
        hoverlabel=dict(bgcolor=NAVY, bordercolor=TEAL, font=dict(color="#ffffff", size=10)),
    )
    axis = dict(gridcolor="rgba(7,27,44,.10)", zeroline=False, tickfont=dict(size=10, color=NAVY),
                title_font=dict(size=10, color=DEEP))
    fig.update_xaxes(**axis)
    fig.update_yaxes(**axis)
    return fig


def frozen(fig):
    """Static charts: hover still works, but no zoom, pan or rescale."""
    fig.update_layout(dragmode=False)
    fig.update_xaxes(fixedrange=True)
    fig.update_yaxes(fixedrange=True)
    return fig


def fmt(value, unit, digits=1):
    return "—" if pd.isna(value) else f"{value:.{digits}f} {unit}"


def esc(x):
    return html.escape(str(x))
