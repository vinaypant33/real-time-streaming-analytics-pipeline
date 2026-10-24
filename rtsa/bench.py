"""Throughput and per-batch latency for different batch sizes.

Batch size is the main knob of a Kinesis-triggered Lambda: bigger batches
amortize per-invocation overhead (here: one SQLite transaction per batch),
smaller ones lower the time an event waits before it is counted.

Batch size also changes how far each partition runs ahead of the others, and
so which late events still make it into an open window: ``counted`` moves a
little between runs while ``counted + too_late`` stays the same.
"""
import time

from .events import generate
from .pipeline import run
from .store import MetricsStore


def percentile(values: list, q: float) -> float:
    if not values:
        return 0.0
    values = sorted(values)
    return values[min(len(values) - 1, int(round(q * (len(values) - 1))))]


def bench(n_events: int = 50_000, batch_sizes=(10, 50, 100, 500), seed: int = 42) -> list:
    events = list(generate(n_events, seed=seed))
    rows = []
    for size in batch_sizes:
        store = MetricsStore()
        started = time.perf_counter()
        pipeline = run(events, store, batch_size=size)
        elapsed = time.perf_counter() - started
        agg = next(m for m in pipeline.mappings if m.function_name == "aggregate-metrics")
        rows.append({
            "batch_size": size,
            "events_per_s": round(n_events / elapsed),
            "invocations": sum(m.stats.invocations for m in pipeline.mappings),
            "aggregate_p50_ms": round(percentile(agg.stats.durations_ms, 0.5), 2),
            "aggregate_p95_ms": round(percentile(agg.stats.durations_ms, 0.95), 2),
            "counted": store.totals()["events"],
            "too_late": store.totals()["too_late"],
        })
        store.close()
    return rows
