"""Anomaly alerts on finalized windows.

When a window becomes final, a few health metrics are compared with the same
metrics over the previous final windows. A robust z-score beyond the threshold
raises an alert (stored once per window and metric).

The baseline is the median and the median absolute deviation (MAD), not the
mean and standard deviation: the first window of a stream is partial, and an
outage that spans two windows would otherwise inflate the standard deviation
enough to hide its own second window. A metric must also move by at least
``min_change`` (relative to the median), so a statistically unusual but
harmless 6% bump in page views does not page anyone. In AWS this would be a small
function triggered by the store's change stream; here the aggregation handler
calls it through its ``on_finalized`` hook.
"""
import statistics

METRICS = {
    "revenue": lambda w: w["revenue"],
    "conversion_rate": lambda w: w["purchases"] / w["page_views"] if w["page_views"] else 0.0,
    "page_views": lambda w: w["page_views"],
}


def zscore(value: float, history: list):
    """Robust z-score: 0.6745 * (x - median) / MAD (comparable to a normal z)."""
    if len(history) < 2:
        return None
    med = statistics.median(history)
    mad = statistics.median(abs(v - med) for v in history)
    if mad == 0:
        return None
    return 0.6745 * (value - med) / mad


def detect(store, finalized: list, history: int = 10, min_history: int = 5, threshold: float = 3.5,
           min_change: float = 0.25) -> list:
    raised = []
    for window_ms in sorted(finalized):
        current = store.window_totals(window_ms)
        past = store.final_windows_before(window_ms, history)
        if current is None or len(past) < min_history:
            continue
        for name, metric in METRICS.items():
            values = [metric(w) for w in past]
            value, baseline = metric(current), statistics.median(values)
            z = zscore(value, values)
            if z is None or abs(z) < threshold:
                continue
            if baseline and abs(value - baseline) / abs(baseline) < min_change:
                continue
            alert = (window_ms, name, round(value, 4), round(baseline, 4), round(z, 2))
            store.add_alert(*alert)
            raised.append(alert)
    return raised


def on_finalized(store, finalized: list) -> None:
    detect(store, finalized)
