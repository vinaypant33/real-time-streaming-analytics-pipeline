import datetime as dt
import json

import pytest

from rtsa.events import generate
from rtsa.handlers.validate import validate
from rtsa.pipeline import Pipeline, run
from rtsa.store import MetricsStore
from rtsa.windows import LATE, ON_TIME, TOO_LATE, Watermark, window_start

T0 = dt.datetime(2026, 1, 5, 9, 0, tzinfo=dt.timezone.utc)


def ev(i, seconds, event_type="page_view", amount=None, user="u1", region="eu-west"):
    e = {"event_id": f"e{i}", "event_type": event_type, "user_id": user, "region": region,
         "ts": (T0 + dt.timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")}
    if amount is not None:
        e["amount"] = amount
    return e


@pytest.fixture()
def store():
    s = MetricsStore()
    yield s
    s.close()


def test_window_start():
    assert window_start(125_000, 60) == 120_000
    assert window_start(120_000, 60) == 120_000


def test_watermark_follows_slowest_partition():
    wm = Watermark(allowed_lateness_s=10)
    wm.observe(300_000, "shard-a")
    wm.observe(100_000, "shard-b")
    assert wm.value_ms == 90_000
    # shard-b is behind, but its window (60-120s) is not final yet
    assert wm.classify(70_000, 60, "shard-b") == LATE
    assert wm.classify(30_000, 60, "shard-b") == TOO_LATE
    assert wm.classify(400_000, 60, "shard-a") == ON_TIME


@pytest.mark.parametrize("event, reason", [
    ({"event_id": "1", "event_type": "page_view", "region": "x", "ts": "2026-01-05T09:00:00Z"}, "missing:user_id"),
    ({"event_id": "1", "event_type": "click", "user_id": "u", "region": "x", "ts": "2026-01-05T09:00:00Z"},
     "unknown_event_type"),
    ({"event_id": "1", "event_type": "page_view", "user_id": "u", "region": "x", "ts": "05/01/2026"}, "bad_ts"),
    ({"event_id": "1", "event_type": "page_view", "user_id": "u", "region": "x", "ts": "2026-01-05T09:00:00"},
     "bad_ts"),
    ({"event_id": "1", "event_type": "purchase", "user_id": "u", "region": "x", "ts": "2026-01-05T09:00:00Z",
      "amount": -3}, "bad_amount"),
])
def test_validation_reasons(event, reason):
    assert validate(json.dumps(event).encode()) == (None, reason)


def test_validation_rejects_non_json():
    assert validate(b"\xff not json") == (None, "not_json")


def test_counts_and_revenue_per_window(store):
    events = [ev(1, 5), ev(2, 10, "add_to_cart"), ev(3, 20, "purchase", 30.0),
              ev(4, 70, "purchase", 12.5, user="u2"), ev(5, 200)]
    run(events, store, partitions=1, allowed_lateness_s=0)
    windows = {w["window_ms"]: w for w in store.windows()}
    first = windows[int(T0.timestamp() * 1000)]
    assert (first["page_views"], first["add_to_cart"], first["purchases"], first["revenue"]) == (1, 1, 1, 30.0)
    assert store.totals()["revenue"] == 42.5
    assert store.totals()["final_windows"] == 2  # 180-240s is still open


def test_duplicates_are_counted_once(store):
    events = [ev(1, 5, "purchase", 10.0), ev(1, 5, "purchase", 10.0), ev(2, 6)]
    run(events, store, partitions=1)
    assert store.totals()["purchases"] == 1
    assert store.totals()["revenue"] == 10.0


def test_too_late_events_do_not_change_final_windows(store):
    events = [ev(1, 5), ev(2, 130), ev(3, 10)]  # e3 arrives after its window closed
    run(events, store, partitions=1, allowed_lateness_s=30, batch_size=1)
    totals = store.totals()
    assert totals["page_views"] == 2 and totals["too_late"] == 1


def test_late_but_within_lateness_is_counted(store):
    events = [ev(1, 50), ev(2, 70), ev(3, 55)]
    run(events, store, partitions=1, allowed_lateness_s=30, batch_size=1)
    totals = store.totals()
    assert totals["page_views"] == 3 and totals["late_events"] == 1


def test_invalid_events_reach_dead_letter_table(store):
    bad = ev(1, 5)
    del bad["user_id"]
    run([bad, ev(2, 6)], store, partitions=1)
    assert store.dead_letter_reasons() == {"missing:user_id": 1}


def test_failed_aggregation_batch_is_retried_without_double_counting(store):
    p = Pipeline(store, partitions=1, batch_size=10)
    mapping = p.mappings[1]
    real = mapping.handler
    calls = {"n": 0}

    def flaky(event, context):
        calls["n"] += 1
        result = real(event, context)
        if calls["n"] == 1:
            raise RuntimeError("lost connection after commit")
        return result

    mapping.handler = flaky
    for i in range(10):
        p.ingest(ev(i, i, "purchase", 1.0))
    p.drain()
    assert mapping.stats.retries == 1
    assert store.totals()["purchases"] == 10


def test_every_event_is_accounted_for(store):
    events = list(generate(5000, seed=3))
    run(events, store)
    t = store.totals()
    valid = [e for e in events if validate(json.dumps(e).encode())[0] is not None]
    duplicates = len(valid) - len({e["event_id"] for e in valid})
    assert duplicates > 0
    # every invalid copy is kept as a dead letter; valid duplicates are dropped
    assert t["dead_letters"] == len(events) - len(valid)
    assert t["events"] + t["too_late"] + duplicates == len(valid)
