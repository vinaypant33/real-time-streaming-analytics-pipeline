from rtsa.alerts import detect, zscore
from rtsa.events import generate
from rtsa.pipeline import run
from rtsa.store import MetricsStore

MINUTE = 60_000


def _window(store, window_ms, views, purchases, revenue_each=10.0):
    with store.transaction() as conn:
        for i in range(views):
            store.add_to_window(conn, window_ms, "eu-west", "page_view", 0.0, f"u{i}", False)
        for i in range(purchases):
            store.add_to_window(conn, window_ms, "eu-west", "purchase", revenue_each, f"u{i}", False)
        store.finalize_until(conn, window_ms + MINUTE, 60)


def test_zscore_needs_variation():
    assert zscore(5, [5, 5, 5]) is None
    assert zscore(5, [1]) is None
    assert round(zscore(4, [1, 2, 3]), 2) == 1.35  # 0.6745 * (4 - 2) / 1


def test_no_alert_without_enough_history():
    s = MetricsStore()
    for k in range(3):
        _window(s, k * MINUTE, 100, 5 + k)
    _window(s, 3 * MINUTE, 100, 0)
    assert detect(s, [3 * MINUTE]) == []


def test_drop_in_purchases_raises_alerts():
    s = MetricsStore()
    for k in range(8):
        _window(s, k * MINUTE, 100 + k, 5 + k % 3)
    _window(s, 8 * MINUTE, 101, 0)
    raised = {a[1] for a in detect(s, [8 * MINUTE])}
    assert {"revenue", "conversion_rate"} <= raised
    assert len(s.alerts()) == len(raised)
    detect(s, [8 * MINUTE])  # re-running does not duplicate alerts
    assert len(s.alerts()) == len(raised)


def test_normal_traffic_raises_nothing():
    s = MetricsStore()
    run(generate(30_000, seed=11), s)
    assert s.alerts() == []



def test_payment_outage_is_detected():
    s = MetricsStore()
    run(generate(30_000, seed=11, payment_outage=(300, 360)), s)
    alerts = s.alerts()
    assert {a["metric"] for a in alerts} >= {"revenue", "conversion_rate"}
    assert all(a["zscore"] < 0 for a in alerts)


def test_outage_spanning_two_windows_alerts_on_both():
    s = MetricsStore()
    run(generate(40_000, seed=11, payment_outage=(300, 420)), s)
    windows = {a["window_ms"] for a in s.alerts() if a["metric"] == "revenue"}
    assert len(windows) == 2
