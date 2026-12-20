"""Shows the stored rule-based risk of one report (spark/jobs/common/risk.py): level now and ahead,
the trend, and the level of each component. Nothing is recomputed."""
import pandas as pd

from config import HIGH_LEVEL, RISK_LABELS
from theme import GRAY, LEVEL_COLOURS


# ---------------------------------------------------------------- reading values (HBase gives strings, Parquet types)
class _Row:
    """A report row (pandas Series or itertuples row) where a missing column reads as None, e.g. data cached
    before a column was added to config.COLUMNS, or old HBase rows."""
    def __init__(self, v):
        self._v = v._v if isinstance(v, _Row) else v

    def __getattr__(self, name):
        return getattr(self._v, name, None)


def level(x):
    """Risk level as int 0-3, None if unknown."""
    return None if x is None or pd.isna(x) else int(x)


def is_true(x):
    return x is True or str(x).lower() == "true"


def label(lvl):
    return "unknown" if lvl is None else RISK_LABELS[lvl]


def colour(lvl):
    return GRAY if lvl is None else LEVEL_COLOURS[lvl]


def tint(lvl, share=0.18):
    """The level colour mixed with white (inline styles: Streamlit drops CSS variables from style attributes)."""
    c = colour(lvl).lstrip("#")
    rgb = [round(int(c[i:i + 2], 16) * share + 255 * (1 - share)) for i in (0, 2, 4)]
    return "#" + "".join(f"{x:02x}" for x in rgb)


def ahead_levels(v):
    """{30: level or None, 60: level or None}: only horizons where weather at the projected point is known."""
    return {h: (level(getattr(v, f"h{h}_risk_level", None)) if is_true(getattr(v, f"h{h}_risk_known", None))
                else None) for h in (30, 60)}


def first_hazard_minutes(v):
    """Earliest look-ahead horizon with a hazard (level >= HIGH_LEVEL), or None."""
    for h, lvl in ahead_levels(v).items():
        if lvl is not None and lvl >= HIGH_LEVEL:
            return h
    return None


def now_level(v):
    """Level now; unknown when there is no weather and no nearby warning (stored as 0 then)."""
    lvl = level(v.risk_level)
    return None if not is_true(v.risk_known) and not level(v.risk_alert) else lvl


def peak_level(v):
    """Worst of now and ahead; used to sort the alert feed."""
    v = _Row(v)
    now, ahead = level(v.risk_level), level(v.risk_level_ahead)
    return max([x for x in (now, ahead) if x is not None], default=-1)


# ---------------------------------------------------------------- HTML
def _chip(title, lvl):
    return (f'<div class="rchip" style="border-color:{colour(lvl)};background:{tint(lvl)}"><span>{title}</span>'
            f'<b>{label(lvl).upper() if lvl is not None else "—"}</b></div>')


def _bar(lvl, top):
    """`top` segments, filled up to the level, in the level's colour."""
    filled = 0 if lvl is None else lvl
    return '<span class="rbar">' + "".join(
        f'<i style="background:{colour(lvl) if k < filled else "#dde3e3"}"></i>' for k in range(top)) + "</span>"


def _row(name, lvl, main):
    return (f'<div class="rrow{" main" if main else ""}"><span class="rname">{name}</span>{_bar(lvl, 3)}'
            f'<span class="rlvl" style="color:{colour(lvl)}">{label(lvl)}</span></div>')


def risk_block(v):
    """HTML block for the vessel card: level now and ahead, trend, and the level of each component.
    Wave and current are unknown without weather (stored as 0 then)."""
    v = _Row(v)
    ahead = ahead_levels(v)
    trend = level(v.risk_trend)
    arrow = ("ahead unknown" if not is_true(v.risk_ahead_known)
             else {1: "↗ worsening", -1: "↘ easing"}.get(trend, "→ steady"))
    driver = v.risk_driver if isinstance(v.risk_driver, str) else None
    weather = is_true(v.risk_known)
    return (
        '<div class="risk">'
        f'<div class="rhead"><span class="rtitle">Risk</span>'
        f'{_chip("now", now_level(v))}<span class="rarrow">→</span>{_chip("+30 min", ahead[30])}'
        f'<span class="rarrow">→</span>{_chip("+60 min", ahead[60])}<span class="rtrend">{arrow}</span></div>'
        + _row("Wave", level(v.risk_wave) if weather else None, driver == "wave")
        + _row("Current", level(v.risk_current) if weather else None, driver == "current")
        + _row("Alert", level(v.risk_alert), driver == "alert")
        + '</div>'
    )


def alert_badge(v):
    """Short level text for an alert card: 'HIGH' now, or 'EXTREME in 30 min' ahead."""
    v = _Row(v)
    if v.risk_status == "approaching_hazard":
        h = first_hazard_minutes(v)
        lvl = level(v.risk_level_ahead)
        return lvl, f"{label(lvl).upper()} in {h} min" if h else label(lvl).upper()
    lvl = level(v.risk_level)
    return lvl, label(lvl).upper()
