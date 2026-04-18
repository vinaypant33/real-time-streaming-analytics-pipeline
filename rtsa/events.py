"""Synthetic e-commerce clickstream.

The generator produces the kind of traffic a web tracker sends to a stream:
mostly page views, a funnel down to purchases, and the usual delivery problems
that a streaming job has to cope with:

* late events (a phone that was offline sends a batch a minute later),
* duplicates (the tracker retries after a timeout, at-least-once delivery),
* malformed events (missing fields, bad timestamps, negative amounts).

Everything is driven by a seeded RNG, so a given seed always gives the same
stream.
"""
import datetime as dt
import json
import random

EVENT_TYPES = ["page_view", "add_to_cart", "checkout", "purchase"]
EVENT_WEIGHTS = [0.72, 0.16, 0.07, 0.05]
REGIONS = ["us-east", "us-west", "eu-west", "ap-south"]
REGION_WEIGHTS = [0.35, 0.2, 0.3, 0.15]
DEVICES = ["web", "ios", "android"]

DEFAULT_START = dt.datetime(2026, 1, 5, 9, 0, 0, tzinfo=dt.timezone.utc)


def _event_id(rng: random.Random) -> str:
    return "%032x" % rng.getrandbits(128)


def _iso(t: dt.datetime) -> str:
    return t.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _corrupt(event: dict, rng: random.Random) -> dict:
    bad = dict(event)
    kind = rng.choice(["missing_user", "bad_ts", "negative_amount", "unknown_type"])
    if kind == "missing_user":
        bad.pop("user_id")
    elif kind == "bad_ts":
        bad["ts"] = "05/01/2026 09:00"
    elif kind == "negative_amount":
        bad["event_type"] = "purchase"
        bad["amount"] = -round(rng.uniform(5, 200), 2)
    else:
        bad["event_type"] = "pageview"
    return bad


def generate(n: int, seed: int = 42, start: dt.datetime = DEFAULT_START, rate_per_sec: float = 40.0,
             n_users: int = 2000, late_fraction: float = 0.03, max_lateness_s: float = 120.0,
             duplicate_fraction: float = 0.005, bad_fraction: float = 0.01, payment_outage=None):
    """Yield n events as dicts, in the order they arrive at the stream.

    Event time moves forward with exponential gaps (``rate_per_sec`` on
    average). Late events carry an event time up to ``max_lateness_s`` older
    than their arrival position.

    ``payment_outage=(from_s, to_s)``, in seconds after ``start``, simulates a
    broken payment provider: users still reach checkout but no purchase
    succeeds. Used to show the anomaly alerts firing.
    """
    rng = random.Random(seed)
    clock = start
    recent = []
    for _ in range(n):
        clock += dt.timedelta(seconds=rng.expovariate(rate_per_sec))

        if recent and rng.random() < duplicate_fraction:
            yield dict(rng.choice(recent))
            continue

        event_type = rng.choices(EVENT_TYPES, EVENT_WEIGHTS)[0]
        if payment_outage and event_type == "purchase":
            offset = (clock - start).total_seconds()
            if payment_outage[0] <= offset < payment_outage[1]:
                event_type = "checkout"
        user = rng.randrange(n_users)
        event_time = clock
        if rng.random() < late_fraction:
            event_time = clock - dt.timedelta(seconds=rng.uniform(1, max_lateness_s))
        event = {
            "event_id": _event_id(rng),
            "event_type": event_type,
            "user_id": f"u{user:05d}",
            "session_id": f"s{user:05d}-{clock.hour:02d}",
            "region": rng.choices(REGIONS, REGION_WEIGHTS)[0],
            "device": rng.choice(DEVICES),
            "ts": _iso(event_time),
        }
        if event_type == "purchase":
            event["amount"] = round(rng.lognormvariate(3.6, 0.6), 2)
        if rng.random() < bad_fraction:
            event = _corrupt(event, rng)

        recent.append(event)
        if len(recent) > 200:
            recent.pop(0)
        yield event


def encode(event: dict) -> bytes:
    return json.dumps(event, separators=(",", ":")).encode()
