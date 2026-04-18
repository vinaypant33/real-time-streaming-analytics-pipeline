"""Live dashboard: a JSON API, a Server-Sent Events feed and one static page.

Each request opens its own read connection to the metrics database (SQLite in
WAL mode lets readers run while the pipeline writes), so the web threads never
share a connection with the pipeline thread.
"""
import json
import time
from pathlib import Path

from flask import Flask, Response, jsonify, send_from_directory

from ..store import MetricsStore

STATIC = Path(__file__).parent / "static"


def snapshot(db_path: str, status_fn=None, windows: int = 30) -> dict:
    store = MetricsStore(db_path)
    try:
        return {
            "generated_at": time.time(),
            "totals": store.totals(),
            "windows": store.windows(windows),
            "regions": store.by_region(),
            "dead_letters": store.dead_letter_reasons(),
            "alerts": store.alerts(),
            "pipeline": status_fn() if status_fn else {},
        }
    finally:
        store.close()


def create_app(db_path: str, status_fn=None, push_interval_s: float = 1.0) -> Flask:
    app = Flask(__name__, static_folder=None)

    @app.get("/")
    def index():
        return send_from_directory(STATIC, "index.html")

    @app.get("/static/<path:name>")
    def static_files(name):
        return send_from_directory(STATIC, name)

    @app.get("/api/summary")
    def summary():
        return jsonify(snapshot(db_path, status_fn))

    @app.get("/api/stream")
    def stream():
        def feed():
            while True:
                yield f"data: {json.dumps(snapshot(db_path, status_fn))}\n\n"
                time.sleep(push_interval_s)

        return Response(feed(), mimetype="text/event-stream",
                        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    @app.get("/healthz")
    def health():
        return {"ok": True}

    return app
