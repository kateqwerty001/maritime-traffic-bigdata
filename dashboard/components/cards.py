"""Cards around the map: KPIs, the selected vessel, latest messages and alerts.
Message and alert cards are clickable and select their vessel."""
import plotly.graph_objects as go
import streamlit as st

from components import prediction, risk
from theme import ALERTING, ALERTS_HEIGHT, DEEP, MSGS_HEIGHT, STATIC, STATUS, esc, fmt, style_chart


def kpis(items):
    """items: (label, value, colour key) tuples."""
    cards = "".join(f'<div class="kpi c-{c}"><div class="kpi-label">{esc(l)}</div>'
                    f'<div class="kpi-value">{esc(v)}</div></div>' for l, v, c in items)
    st.markdown(f'<div class="kpis">{cards}</div>', unsafe_allow_html=True)


def _pick(key, mmsi):
    st.session_state[f"{key}_picked"] = str(mmsi)


def _clickable(html_card, key, mmsi, card_id):
    """An HTML card with an invisible button stretched over it (see .st-key-card_* in style.css)."""
    with st.container(key=f"card_{key}_{card_id}"):
        st.markdown(html_card, unsafe_allow_html=True)
        st.button("Open", key=f"btn_{key}_{card_id}", on_click=_pick, args=(key, mmsi))


def message_feed(snap, key, n=30):
    """Box with the newest AIS messages: three visible, scroll for older ones."""
    msgs = snap.sort_values("time_utc", ascending=False).head(n)
    st.markdown('<div class="feed-title">Latest messages <span class="hint">scroll ↓ older</span></div>',
                unsafe_allow_html=True)
    with st.container(height=MSGS_HEIGHT, key=f"msgs_{key}"):
        for i, r in enumerate(msgs.itertuples()):
            label, _ = STATUS[r.risk_status]
            _clickable(
                f'<div class="msg c-{r.risk_status}"><div class="top"><span class="ship">{esc(r.ShipName)}</span>'
                f'<span class="time">{r.time_utc:%H:%M:%S}</span></div>'
                f'<div class="meta">MMSI {r.MMSI} · {esc(r.vessel_category)} · <b>{label}</b></div>'
                f'<div class="meta">{r.Latitude:.4f}, {r.Longitude:.4f} · {fmt(r.Sog, "kn")} · {fmt(r.Cog, "°", 0)}</div></div>',
                key, r.MMSI, f"msg{i}")


def _sorted_alerts(df):
    """Worst level first (now or ahead), then vessels already in a hazard, then the newest report."""
    return (df.assign(_peak=[risk.peak_level(r) for r in df.itertuples()],
                      _now=(df["risk_status"] == "in_hazard").astype(int))
              .sort_values(["_peak", "_now", "time_utc"], ascending=False)
              .drop(columns=["_peak", "_now"]))


def _alert_card(r, key, card_id, muted=False):
    status, _ = STATUS[r.risk_status]
    lvl, badge = risk.alert_badge(r)
    if r.risk_status == "approaching_hazard":
        cause = ""  # the stored driver describes the current position, not the hazard ahead
    else:
        cause = f" · cause: {esc(r.risk_driver)}" if isinstance(r.risk_driver, str) else ""
    _clickable(
        f'<div class="alert c-{r.risk_status}{" muted" if muted else ""}"><div class="top">'
        f'<span class="pill">{status.upper()}</span>'
        f'<span class="lvl" style="background:{risk.colour(lvl)}">{esc(badge)}</span>'
        f'<span class="time">{r.time_utc:%H:%M} UTC</span></div>'
        f'<div class="ship">{esc(r.ShipName)}</div>'
        f'<div class="meta">{esc(r.vessel_category)} · waves {fmt(r.wave_height, "m")}{cause}</div></div>',
        key, r.MMSI, card_id)


def alert_feed(snap, key):
    """Vessels in or approaching a hazard, worst level first, then vessels leaving one (still in it, easing)."""
    alerts = _sorted_alerts(snap[snap["risk_status"].isin(ALERTING)])
    leaving = _sorted_alerts(snap[snap["risk_status"] == "leaving_hazard"])
    st.markdown(f'<div class="feed-title">Alerts · {len(alerts)}</div>', unsafe_allow_html=True)
    if alerts.empty:
        st.markdown('<div class="calm">Calm seas<br><small>No vessels in or approaching a hazard</small></div>',
                    unsafe_allow_html=True)
    if alerts.empty and leaving.empty:
        return
    with st.container(height=ALERTS_HEIGHT, key=f"alerts_{key}"):
        for i, r in enumerate(alerts.head(40).itertuples()):
            _alert_card(r, key, f"al{i}")
        if len(leaving):
            st.markdown(f'<div class="feed-sub">Leaving hazard · {len(leaving)}'
                        '<span class="hint">still in it, easing ahead</span></div>', unsafe_allow_html=True)
            for i, r in enumerate(leaving.head(20).itertuples()):
                _alert_card(r, key, f"lv{i}", muted=True)


def vessel_card(snap, key, get_track):
    """Search box + details of the selected vessel. Returns its track (for the map) or None."""
    names = dict(zip(snap["MMSI"], snap["ShipName"]))
    options = sorted(snap["MMSI"], key=lambda x: str(names[x]))
    picked = st.session_state.pop(f"{key}_picked", None)  # set by a click on the map or on a card
    if picked is not None:
        match = [o for o in options if str(o) == picked]
        if match:
            st.session_state[f"{key}_vessel"] = match[0]
    chosen = st.selectbox("Vessel details", options, index=None, key=f"{key}_vessel",
                          placeholder="Click a vessel on the map or search",
                          format_func=lambda x: f"{names.get(x, x)} ({x})")
    if not chosen:
        return None
    v = snap[snap["MMSI"] == chosen].iloc[0]
    label, _ = STATUS[v.risk_status]
    stats = [("Speed", fmt(v.Sog, "kn")), ("Course", fmt(v.Cog, "°", 0)),
             ("Waves", fmt(v.wave_height, "m")), ("Sea speed", fmt(v.ocean_current_velocity, "km/h"))]
    st.markdown(
        f'<div class="vcard c-{v.risk_status}"><div class="top"><span class="name">{esc(v.ShipName)}</span>'
        f'<span class="status-chip c-{v.risk_status}">{label}</span></div>'
        f'<div class="sub">{esc(v.vessel_category)} · MMSI {chosen}</div>'
        f'<div class="stats">{"".join(f"<div><span>{k}</span><b>{val}</b></div>" for k, val in stats)}</div>'
        f'{risk.risk_block(v)}{prediction.prediction_block(v) if key == "live" else ""}</div>',
        unsafe_allow_html=True)
    t = get_track(chosen)
    fig = go.Figure(go.Scatter(x=t["time_utc"], y=t["Sog"], mode="lines+markers", line=dict(color=DEEP, width=3),
                               marker=dict(size=5, color=DEEP), fill="tozeroy", fillcolor="rgba(111,179,193,0.30)",
                               hovertemplate="%{x|%H:%M} · %{y:.1f} kn<extra></extra>"))
    fig.update_layout(title="Speed over ground, kn")
    fig = style_chart(fig, 210)
    fig.update_layout(margin=dict(l=0, r=0, t=40, b=0), title_font=dict(size=11), font=dict(size=9))
    fig.update_xaxes(tickfont=dict(size=9))
    fig.update_yaxes(tickfont=dict(size=9))
    st.plotly_chart(fig, use_container_width=True, config=STATIC, key=f"{key}_speed")
    return t
