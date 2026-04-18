"""Anomaly alerts on finalized windows.

When a window becomes final, a few health metrics are compared with the same
metrics over the previous final windows. A z-score beyond the threshold raises
an alert (stored once per window and metric). In AWS this would be a small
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
    if len(history) < 2:
        return None
    sd = statistics.stdev(history)
    if sd == 0:
        return None
    return (value - statistics.mean(history)) / sd


def detect(store, finalized: list, history: int = 10, min_history: int = 5, threshold: float = 3.0) -> list:
    raised = []
    for window_ms in sorted(finalized):
        current = store.window_totals(window_ms)
        past = store.final_windows_before(window_ms, history)
        if current is None or len(past) < min_history:
            continue
        for name, metric in METRICS.items():
            values = [metric(w) for w in past]
            z = zscore(metric(current), values)
            if z is not None and abs(z) >= threshold:
                alert = (window_ms, name, round(metric(current), 4), round(statistics.mean(values), 4), round(z, 2))
                store.add_alert(*alert)
                raised.append(alert)
    return raised


def on_finalized(store, finalized: list) -> None:
    detect(store, finalized)
