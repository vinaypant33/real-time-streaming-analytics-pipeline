# Real Time Streaming Analytics Pipeline

A streaming pipeline for e-commerce clickstream events: events go onto a
partitioned stream, Lambda-style functions validate and aggregate them into
one-minute event-time windows, anomalies raise alerts, and a live dashboard
shows the numbers as they change.

**My role:** Data Engineer

Kafka, Kinesis and AWS Lambda were not available where this was built, so the
pipeline runs on local stand-ins that keep their behaviour: an in-process
partitioned log with consumer-group offsets in place of Kafka/Kinesis, and a
poller that invokes handlers exactly like Lambda's Kinesis trigger (same event
document, batch size, partial batch failures, retries, on-failure destination).
The handlers themselves have the real `handler(event, context)` signature.
Adapters for Kafka and Kinesis (`rtsa/adapters/`) and a SAM template
(`deploy/template.yaml`) are included but **untested**: they were never run
against a broker or an AWS account.

## What it does

1. **Generate** a seeded clickstream (page view -> add to cart -> checkout ->
   purchase) with the problems real trackers have: ~3% late events (up to 2
   minutes), ~0.5% duplicates, ~1% malformed events.
2. **Validate** (`validate-events`): parse, type-check and normalize; bad
   events go to an `events.invalid` stream with a reason and are stored as
   dead letters, never dropped silently.
3. **Aggregate** (`aggregate-metrics`): tumbling one-minute windows on event
   time per region (views, carts, checkouts, purchases, revenue, distinct
   users). Watermark per partition, 30 s allowed lateness; events for an
   already-final window are counted as "too late" instead of changing it.
4. **Exactly-once counts on at-least-once delivery**: event-id de-duplication
   and the window update share one SQLite transaction per batch, so retries
   and duplicate sends do not double count.
5. **Alert** when a window becomes final and its revenue, conversion rate or
   page views deviate from the previous ten final windows (robust z-score,
   median/MAD).
6. **Dashboard**: Flask JSON API plus a Server-Sent Events feed; one static
   page with KPI tiles, a per-window chart, the funnel, regions, function lag
   and alerts.

Details: [`docs/architecture.md`](docs/architecture.md)

## Run it

Python 3.9+. No packages for the pipeline; Flask for the dashboard; pytest for
the tests.

```bash
python -m rtsa run --events 50000                    # replay a stream, print windows and stats
python -m rtsa run --events 50000 --outage 600:720   # same, with a 2-minute payment outage
python -m rtsa live                                  # live stream + dashboard on http://127.0.0.1:8050
python -m rtsa bench                                 # throughput / latency vs batch size
python -m pytest -q
```

`live` runs event time 10x faster than the clock (`--speedup`), so a window
closes every 6 seconds.

## Layout

```
rtsa/events.py            seeded clickstream generator (late, duplicate, malformed events, outages)
rtsa/stream.py            partitioned log: key hashing, offsets, consumer-group commits
rtsa/lambda_runtime.py    Kinesis-shaped events, Lambda context, event source mapping
rtsa/handlers/            validate, aggregate and dead-letter functions
rtsa/windows.py           window assignment and per-partition watermark
rtsa/store.py             SQLite metrics store (idempotent, one transaction per batch)
rtsa/alerts.py            anomaly detection on finalized windows
rtsa/pipeline.py          wiring: topics, functions, store
rtsa/live.py              paced producer for live mode
rtsa/dashboard/           Flask app and static page
rtsa/bench.py             batch-size benchmark
rtsa/adapters/            Kafka and Kinesis adapters (untested)
deploy/template.yaml      SAM template for the validate function (untested)
tests/                    pytest suite (39 tests)
```

## Results on the synthetic stream

50,000 events (seed 42, ~21 minutes of event time at 40 events/s, 4 partitions,
batch size 100), on a Windows laptop:

| | |
|---|---|
| Throughput, end to end | ~20,000-27,000 events/s (single process) |
| Counted in windows | 48,516 |
| Late but counted (within 30 s) | 795 |
| Too late (window already final) | 716 |
| Dead letters | 493 (`missing:user_id` 125, `bad_amount` 124, `unknown_event_type` 122, `bad_ts` 122) |
| Duplicates dropped | the rest (every event is accounted for; tested) |
| Revenue / conversion | 102,438.56 / 6.81% purchases per page view |
| Alerts on normal traffic | 0 (also 0 for seeds 1-5) |
| Aggregate batch latency | p50 1.7 ms, p95 2.8 ms |

With `--outage 600:720` (no purchase succeeds for two minutes) both outage
windows raise revenue and conversion alerts (z between -7.6 and -14.2) and
nothing else fires. The first alerting version used mean and standard
deviation and caught only the first of the two windows; the median/MAD
baseline fixed that.

`python -m rtsa bench` (same 50,000 events):

| batch size | events/s | invocations | aggregate p95 ms |
|---|---|---|---|
| 10 | 25,211 | 10,401 | 0.27 |
| 50 | 28,598 | 2,217 | 1.11 |
| 100 | 24,232 | 1,128 | 2.72 |
| 500 | 25,126 | 900 | 3.27 |

Throughput is flat here because the local "invocation" is a function call;
with real Lambda the per-invocation overhead makes larger batches matter much
more. Batch size also shifts a few late events between "counted" and "too
late" (counted + too late stays constant), since it changes how far each
partition runs ahead.

## Next steps

- Port the metrics store to DynamoDB (conditional writes on `event_id`) and
  run the adapters against LocalStack or a real stream
- Idle-partition handling for the watermark (an empty partition holds it back)
- Session windows and per-device funnels
- Replay command for dead letters after a fix
