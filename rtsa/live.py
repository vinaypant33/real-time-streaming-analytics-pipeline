"""Run the pipeline continuously against a paced synthetic producer.

Event time runs ``speedup`` times faster than wall-clock time, so with the
default one-minute windows a window closes every few seconds and the
dashboard has something to show. A single thread produces and then lets each
function poll, which mirrors one Lambda poller per shard without sharing the
SQLite connection between threads.
"""
import datetime as dt
import threading
import time

from .events import generate
from .pipeline import Pipeline


class LiveRunner(threading.Thread):
    def __init__(self, pipeline: Pipeline, rate: float = 40.0, speedup: float = 10.0, seed: int = 42,
                 max_events: int = None, tick_s: float = 0.2):
        super().__init__(daemon=True, name="rtsa-live")
        self.pipeline = pipeline
        self.rate = rate
        self.speedup = speedup
        self.seed = seed
        self.max_events = max_events
        self.tick_s = tick_s
        self.produced = 0
        self._halt = threading.Event()

    def stop(self) -> None:
        self._halt.set()

    def run(self) -> None:
        start = dt.datetime.now(dt.timezone.utc)
        n = self.max_events or 10**12
        stream = generate(n, seed=self.seed, start=start, rate_per_sec=self.rate)
        wall_rate = self.rate * self.speedup
        began = time.monotonic()
        for event in stream:
            if self._halt.is_set():
                break
            self.pipeline.ingest(event)
            self.produced += 1
            due = began + self.produced / wall_rate
            now = time.monotonic()
            if due > now + self.tick_s or self.produced % 500 == 0:
                self.pipeline.pump()
                time.sleep(max(0.0, due - time.monotonic()))
        self.pipeline.drain()

    def status(self) -> dict:
        return {"produced": self.produced, "events_per_s_wall": self.rate * self.speedup,
                "speedup": self.speedup, **self.pipeline.status()}
