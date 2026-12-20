"""Shows the latest manoeuvre prediction of one vessel (written to HBase by the streaming job). Live only."""
import pandas as pd

from config import PRED_STALE_MIN
from theme import GRAY, LEVEL_COLOURS, esc

LIKELY, UNLIKELY = LEVEL_COLOURS[2], "#6f9c8d"

EXPLAINER = (
    '<span class="rinfo">i<span class="rinfo-card">'
    '<b>Manoeuvre</b>: speed changes by ≥ 2 kn or course by ≥ 20° within the next 15 min. '
    'Gradient-boosted trees on the last 15 min of movement, the vessel, the sea state, warnings and the '
    'rule-based risk; scored every 5 min for moving vessels. <b>Likely</b> from {thr:.0%}. '
    'Experimental model, not validated for live use.'
    '</span></span>'
)


def _num(x):
    return None if x is None or pd.isna(x) else float(x)


def prediction_block(v):
    """HTML block for the Live vessel card: probability of a manoeuvre in the next 15 min."""
    score = _num(getattr(v, "pred_score", None))
    thr = _num(getattr(v, "pred_threshold", None)) or 0.35
    head = (f'<div class="rhead"><span class="rtitle">Manoeuvre · next 15 min</span>'
            f'{EXPLAINER.format(thr=thr)}</div>')
    if score is None:
        return (f'<div class="risk pred">{head}'
                '<div class="pnone">— no forecast (not moving or not enough history)</div></div>')

    t = getattr(v, "pred_time", None)
    age = pd.Timestamp.utcnow().tz_localize(None) - t if t is not None and not pd.isna(t) else None
    old = age is None or age > pd.Timedelta(minutes=PRED_STALE_MIN)
    likely = score >= thr
    c = GRAY if old else (LIKELY if likely else UNLIKELY)
    when = f"forecast {t:%H:%M} UTC" if age is not None else "forecast time unknown"
    model = getattr(v, "pred_model", None)
    meta = when + (f" · {esc(model)}" if isinstance(model, str) else "") + (" · outdated" if old else "")
    return (
        f'<div class="risk pred{" old" if old else ""}">{head}'
        f'<div class="prow"><b style="color:{c}">{"Likely" if likely else "Unlikely"} · {score:.0%}</b>'
        f'<span class="pbar"><span style="width:{score:.0%};background:{c}"></span>'
        f'<i style="left:{thr:.0%}" title="threshold {thr:.0%}"></i></span></div>'
        f'<div class="pmeta">{meta}</div></div>'
    )
