"""Channel Watch: maritime traffic and weather risk in the English Channel.
Entry point: page setup, header, view switcher. Each view lives in views/."""
import streamlit as st

st.set_page_config(page_title="Channel Watch", layout="wide", initial_sidebar_state="collapsed")

from config import DEFAULT_VESSEL_TYPES  # noqa: E402  (set_page_config must run first)
from data import hdfs_client  # noqa: E402
from theme import inject_assets  # noqa: E402
from views import history, live, replay  # noqa: E402

inject_assets()

# ---------------------------------------------------------------- archive (Replay, History)
positions, load_error = None, None
try:
    positions = hdfs_client.get_positions()
except Exception as e:
    load_error = f"{type(e).__name__}: {e}"
vessel_types = (sorted(positions["vessel_category"].dropna().unique()) if positions is not None
                else DEFAULT_VESSEL_TYPES)

# ---------------------------------------------------------------- header: title + view switcher
# st.tabs can jump back to the first tab when the page reruns (e.g. after a map click),
# so the chosen view is kept in session state instead.
VIEWS = ["Live", "Replay", "History"]
st.session_state.setdefault("view", VIEWS[0])


def keep_view():  # clicking the active button again would deselect it; keep the previous view
    if st.session_state.view_pick is None:
        st.session_state.view_pick = st.session_state.view
    st.session_state.view = st.session_state.view_pick


title_col, nav_col = st.columns([1.5, 4.55], vertical_alignment="center")
with title_col:
    archive = (f"{positions['time_utc'].min():%d %b} – {positions['time_utc'].max():%d %b %Y}"
               if positions is not None else "no archive loaded")
    st.markdown(f'<div class="app-title">Channel Watch</div>'
                f'<div class="app-sub">English Channel · archive {archive}</div>', unsafe_allow_html=True)
with nav_col, st.container(key="nav"):
    st.segmented_control("View", VIEWS, default=st.session_state.view, key="view_pick",
                         on_change=keep_view, label_visibility="collapsed")

# ---------------------------------------------------------------- the chosen view
view = st.session_state.view
if view == "Live":
    live.show(vessel_types)
elif view == "Replay":
    replay.show(positions, load_error, vessel_types)
else:
    history.show(positions)
