"""Command line.

    python -m rtsa run --events 50000          # replay a synthetic stream and print a summary
    python -m rtsa live --port 8050            # paced live stream + dashboard at http://127.0.0.1:8050
    python -m rtsa windows --db metrics.db     # show the last windows of a metrics store
    python -m rtsa bench                       # throughput and batch latency vs batch size
"""
import argparse
import datetime as dt
import os
import statistics
import time

from .events import generate
from .pipeline import run
from .store import MetricsStore


def _fmt_window(ms: int) -> str:
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).strftime("%H:%M")


def print_windows(store: MetricsStore, limit: int) -> None:
    print(f"{'window':>6} {'final':>5} {'views':>6} {'carts':>6} {'buys':>5} {'revenue':>10} {'users':>6} {'late':>5}")
    for w in store.windows(limit):
        print(f"{_fmt_window(w['window_ms']):>6} {'yes' if w['is_final'] else 'open':>5} {w['page_views']:>6} "
              f"{w['add_to_cart']:>6} {w['purchases']:>5} {w['revenue']:>10.2f} {w['active_users']:>6} "
              f"{w['late_events']:>5}")


def outage(value: str):
    """'600:720' -> (600, 720) seconds after the stream starts."""
    start, end = (float(x) for x in value.split(":"))
    return start, end


def cmd_run(args) -> None:
    if args.db != ":memory:" and os.path.exists(args.db):
        os.remove(args.db)
    store = MetricsStore(args.db)
    started = time.perf_counter()
    pipeline = run(generate(args.events, seed=args.seed, rate_per_sec=args.rate, payment_outage=args.outage), store,
                   partitions=args.partitions, window_s=args.window, allowed_lateness_s=args.lateness,
                   batch_size=args.batch_size)
    elapsed = time.perf_counter() - started

    t = store.totals()
    print(f"processed {args.events:,} events in {elapsed:.2f}s ({args.events / elapsed:,.0f} events/s)\n")
    print_windows(store, args.show)
    print(f"\ncounted {t['events']:,}  late-but-counted {t['late_events']:,}  too late {t['too_late']:,}  "
          f"dead letters {t['dead_letters']:,}  final windows {t['final_windows']}")
    print(f"revenue {t['revenue']:,.2f}  conversion (purchases / page views) {t['conversion_rate']:.2%}")
    print(f"dead-letter reasons: {store.dead_letter_reasons()}")
    for a in reversed(store.alerts()):
        print(f"ALERT {_fmt_window(a['window_ms'])} {a['metric']}: {a['value']} vs baseline {a['baseline']} (z={a['zscore']})")
    print()
    for m in pipeline.mappings:
        d = sorted(m.stats.durations_ms)
        p95 = d[int(len(d) * 0.95) - 1] if d else 0
        print(f"{m.function_name:<20} invocations {m.stats.invocations:>5}  retries {m.stats.retries}  "
              f"dlq {m.stats.sent_to_dlq}  batch ms p50 {statistics.median(d) if d else 0:.2f} p95 {p95:.2f}")


def cmd_live(args) -> None:
    from .dashboard.app import create_app
    from .live import LiveRunner
    from .pipeline import Pipeline

    if os.path.exists(args.db):
        os.remove(args.db)
    pipeline = Pipeline(MetricsStore(args.db), partitions=args.partitions, window_s=args.window,
                        allowed_lateness_s=args.lateness)
    runner = LiveRunner(pipeline, rate=args.rate, speedup=args.speedup, seed=args.seed)
    runner.start()
    print(f"streaming ~{args.rate * args.speedup:.0f} events/s into {args.db}; dashboard on http://{args.host}:{args.port}")
    create_app(args.db, runner.status).run(host=args.host, port=args.port, threaded=True)


def cmd_bench(args) -> None:
    from .bench import bench

    rows = bench(args.events, args.batch_sizes)
    print(f"{'batch':>6} {'events/s':>9} {'invocations':>11} {'agg p50 ms':>10} {'agg p95 ms':>10} {'counted':>8} {'too late':>8}")
    for r in rows:
        print(f"{r['batch_size']:>6} {r['events_per_s']:>9,} {r['invocations']:>11,} {r['aggregate_p50_ms']:>10} "
              f"{r['aggregate_p95_ms']:>10} {r['counted']:>8,} {r['too_late']:>8,}")


def cmd_windows(args) -> None:
    if not os.path.exists(args.db):
        raise SystemExit(f"no metrics database at {args.db}; create one with: python -m rtsa run --db {args.db}")
    store = MetricsStore(args.db)
    print_windows(store, args.show)


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(prog="rtsa", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    r = sub.add_parser("run", help="replay a synthetic stream through the pipeline")
    r.add_argument("--events", type=int, default=20_000)
    r.add_argument("--seed", type=int, default=42)
    r.add_argument("--rate", type=float, default=40.0, help="average events per second of event time")
    r.add_argument("--partitions", type=int, default=4)
    r.add_argument("--window", type=int, default=60, help="window size in seconds")
    r.add_argument("--lateness", type=int, default=30, help="allowed lateness in seconds")
    r.add_argument("--batch-size", type=int, default=100)
    r.add_argument("--db", default=":memory:")
    r.add_argument("--show", type=int, default=10, help="windows to print")
    r.add_argument("--outage", type=outage, help="simulate a payment outage, e.g. 600:720 (seconds of event time)")
    r.set_defaults(func=cmd_run)

    lv = sub.add_parser("live", help="run a paced live stream and serve the dashboard")
    lv.add_argument("--rate", type=float, default=40.0, help="events per second of event time")
    lv.add_argument("--speedup", type=float, default=10.0, help="event time runs this much faster than real time")
    lv.add_argument("--seed", type=int, default=42)
    lv.add_argument("--partitions", type=int, default=4)
    lv.add_argument("--window", type=int, default=60)
    lv.add_argument("--lateness", type=int, default=30)
    lv.add_argument("--db", default="live.db")
    lv.add_argument("--host", default="127.0.0.1")
    lv.add_argument("--port", type=int, default=8050)
    lv.set_defaults(func=cmd_live)

    w = sub.add_parser("windows", help="print the latest windows from a metrics database")
    w.add_argument("--db", default="metrics.db")
    w.add_argument("--show", type=int, default=15)
    w.set_defaults(func=cmd_windows)

    b = sub.add_parser("bench", help="throughput and latency for several batch sizes")
    b.add_argument("--events", type=int, default=50_000)
    b.add_argument("--batch-sizes", type=lambda v: [int(x) for x in v.split(",")], default=[10, 50, 100, 500])
    b.set_defaults(func=cmd_bench)

    args = ap.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
