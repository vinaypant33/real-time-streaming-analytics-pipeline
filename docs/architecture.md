# Architecture

```mermaid
flowchart LR
    gen[tracker / generator] -->|key = user_id| raw[(events.raw\n4 partitions)]
    raw --> v[validate-events]
    v --> clean[(events.clean\n4 partitions)]
    v --> inv[(events.invalid)]
    clean --> a[aggregate-metrics]
    inv --> d[store-dead-letters]
    a --> db[(metrics store\nSQLite)]
    d --> db
    a -. windows finalized .-> al[alerts]
    al --> db
    db --> ui[dashboard\nJSON + SSE]
    v & a & d -. retries exhausted .-> dlq[(events.dlq)]
```

## Local stand-ins and what they replace

| Here | In production | Notes |
|---|---|---|
| `rtsa.stream.Broker` | Kafka topic / Kinesis stream | partitions, key hashing, offsets, consumer-group commits; no retention or replication |
| `rtsa.lambda_runtime.EventSourceMapping` | Lambda's Kinesis trigger | batch size, one batch in flight per shard, `ReportBatchItemFailures`, max retries, on-failure destination |
| `rtsa.handlers.*` | Lambda functions | same `handler(event, context)` signature and Kinesis event document |
| `rtsa.store.MetricsStore` | DynamoDB / Timestream | one transaction per batch; `processed_events` gives idempotency |
| `rtsa.dashboard` | QuickSight / Grafana, or this app on a container | reads only |

Adapters for the real services are in `rtsa/adapters/` and `deploy/template.yaml`.
They have **not** been run: no broker or AWS account was used for this project.

## Delivery guarantees

The stream delivers at least once: a batch is re-sent when the handler raises
or reports item failures, and the tracker itself sends some events twice. The
aggregate function turns that into exactly-once *counts*:

1. every event id is inserted into `processed_events` with `INSERT OR IGNORE`;
   only a successful insert is counted;
2. the window counters, the de-dup insert and the watermark update for a batch
   share one SQLite transaction, so a failed batch leaves nothing behind.

`tests/test_pipeline.py::test_failed_aggregation_batch_is_retried_without_double_counting`
forces a failure *after* the handler did its work and checks the totals.

## Time

* Windows are one-minute tumbling windows on **event time**.
* Each partition tracks the newest event time it has seen; the watermark is
  the slowest partition's value minus the allowed lateness (30 s by default).
* A window is final once its end is behind the watermark. Events that arrive
  for a final window are stored in `too_late` and shown on the dashboard, not
  added to numbers already published.

The generator sends ~3% of events up to two minutes late, so with 30 s of
allowed lateness roughly half of the late events are still counted and the
rest show up as too late. Raising `--lateness` trades freshness for
completeness.

## Alerts

When a window becomes final, revenue, conversion rate and page views are
compared with the previous ten final windows using a robust z-score (median
and MAD). An alert needs |z| >= 3.5 *and* a change of at least 25% from the
median. The first version used mean and standard deviation; a partial first
window and the first window of a two-minute outage inflated the deviation
enough that real outages were missed, which is why the baseline is robust now.
