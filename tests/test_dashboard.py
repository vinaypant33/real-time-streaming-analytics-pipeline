import json

import pytest

from rtsa.dashboard.app import create_app
from rtsa.events import generate
from rtsa.live import LiveRunner
from rtsa.pipeline import Pipeline, run
from rtsa.store import MetricsStore


@pytest.fixture()
def db(tmp_path):
    path = str(tmp_path / "metrics.db")
    store = MetricsStore(path)
    run(generate(3000, seed=5), store)
    store.close()
    return path


def test_summary_endpoint(db):
    client = create_app(db, lambda: {"validate-events": {"lag": 0}}).test_client()
    data = client.get("/api/summary").get_json()
    assert data["totals"]["events"] > 2800
    assert data["windows"] and {"page_views", "revenue", "active_users", "is_final"} <= data["windows"][0].keys()
    assert {r["region"] for r in data["regions"]} == {"us-east", "us-west", "eu-west", "ap-south"}
    assert data["pipeline"]["validate-events"]["lag"] == 0


def test_event_stream_sends_snapshots(db):
    client = create_app(db, push_interval_s=0).test_client()
    resp = client.get("/api/stream", buffered=False)
    assert resp.mimetype == "text/event-stream"
    chunk = next(iter(resp.response))
    chunk = chunk.decode() if isinstance(chunk, bytes) else chunk
    assert chunk.startswith("data: ")
    assert "totals" in json.loads(chunk[len("data: "):])
    resp.close()


def test_index_page_is_served(db):
    client = create_app(db).test_client()
    page = client.get("/")
    assert page.status_code == 200 and b"EventSource" in page.data
    page.close()


def test_live_runner_produces_and_drains(tmp_path):
    store = MetricsStore(str(tmp_path / "live.db"))
    runner = LiveRunner(Pipeline(store), rate=50, speedup=1000, max_events=2000)
    runner.start()
    runner.join(timeout=30)
    assert not runner.is_alive()
    assert runner.produced == 2000
    assert runner.status()["aggregate-metrics"]["lag"] == 0
    assert store.totals()["events"] > 1900
