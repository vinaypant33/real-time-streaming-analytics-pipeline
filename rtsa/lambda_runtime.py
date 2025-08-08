"""Invoke Lambda-shaped handlers the way a Kinesis event source mapping does.

Handlers in ``rtsa.handlers`` have the AWS signature ``handler(event, context)``
and receive the same event document Lambda sends for a Kinesis trigger
(``Records[].kinesis.data`` base64-encoded). That keeps them deployable as-is;
only this module, which plays the part of the AWS poller, is local.

Behaviour copied from the real event source mapping:

* one batch in flight per partition (shard), records in offset order;
* ``ReportBatchItemFailures``: a handler may return
  ``{"batchItemFailures": [{"itemIdentifier": <sequenceNumber>}]}``; the
  checkpoint then advances only up to the first failed record and the batch is
  retried from there;
* an exception retries the whole batch;
* after ``max_retries`` the failed records go to the on-failure destination
  (a dead-letter topic here) and the mapping moves on, so one poison record
  cannot block a shard forever.
"""
import base64
import time
import uuid
from dataclasses import dataclass, field

from .stream import Broker


def kinesis_event(records, stream_name: str, region: str = "local") -> dict:
    arn = f"arn:aws:kinesis:{region}:000000000000:stream/{stream_name}"
    return {"Records": [{
        "kinesis": {
            "kinesisSchemaVersion": "1.0",
            "partitionKey": r.key,
            "sequenceNumber": str(r.offset),
            "data": base64.b64encode(r.value).decode(),
            "approximateArrivalTimestamp": r.timestamp_ms / 1000,
        },
        "eventSource": "aws:kinesis",
        "eventVersion": "1.0",
        "eventID": f"shardId-{r.partition:012d}:{r.offset}",
        "eventName": "aws:kinesis:record",
        "eventSourceARN": arn,
        "awsRegion": region,
    } for r in records]}


def decode_record(record: dict) -> bytes:
    """The payload of one record of a Kinesis-triggered Lambda event."""
    return base64.b64decode(record["kinesis"]["data"])


class Context:
    """The subset of the Lambda context object handlers tend to use."""

    def __init__(self, function_name: str, timeout_s: float = 60.0):
        self.function_name = function_name
        self.function_version = "$LATEST"
        self.aws_request_id = str(uuid.uuid4())
        self.memory_limit_in_mb = 256
        self._deadline = time.monotonic() + timeout_s

    def get_remaining_time_in_millis(self) -> int:
        return max(0, int((self._deadline - time.monotonic()) * 1000))


@dataclass
class MappingStats:
    invocations: int = 0
    records_in: int = 0
    retries: int = 0
    errors: int = 0
    sent_to_dlq: int = 0
    durations_ms: list = field(default_factory=list)


class EventSourceMapping:
    def __init__(self, broker: Broker, topic: str, handler, function_name: str,
                 batch_size: int = 100, max_retries: int = 2, dlq_topic: str = None):
        self.broker = broker
        self.topic = topic
        self.handler = handler
        self.function_name = function_name
        self.group = f"lambda-{function_name}"
        self.batch_size = batch_size
        self.max_retries = max_retries
        self.dlq_topic = dlq_topic
        self.stats = MappingStats()
        self._attempts = {}

    def lag(self) -> int:
        return self.broker.lag(self.group, self.topic)

    def _invoke(self, records):
        """Run the handler on a batch.

        Returns ``(retry_from, failed)``: the first offset to retry from (None
        on success) and the records known to have failed. When the handler
        raises, every record counts as failed.
        """
        event = kinesis_event(records, self.topic)
        self.stats.invocations += 1
        started = time.perf_counter()
        try:
            result = self.handler(event, Context(self.function_name))
        except Exception:
            self.stats.errors += 1
            return records[0].offset, list(records)
        finally:
            self.stats.durations_ms.append((time.perf_counter() - started) * 1000)
        ids = {str(f["itemIdentifier"]) for f in (result or {}).get("batchItemFailures", [])}
        if not ids:
            return None, []
        self.stats.errors += 1
        failed = [r for r in records if str(r.offset) in ids]
        return failed[0].offset, failed

    def _dead_letter(self, records) -> None:
        self.stats.sent_to_dlq += len(records)
        if self.dlq_topic is None:
            return
        for r in records:
            self.broker.produce(self.dlq_topic, r.key, r.value)

    def poll_partition(self, partition: int) -> int:
        """Process one batch from ``partition``; returns records checkpointed."""
        start = self.broker.committed(self.group, self.topic, partition)
        records = self.broker.fetch(self.topic, partition, start, self.batch_size)
        if not records:
            return 0
        self.stats.records_in += len(records)
        retry_from, failed = self._invoke(records)
        if retry_from is None:
            new_offset = records[-1].offset + 1
        else:
            attempts = self._attempts.get((partition, retry_from), 0) + 1
            if attempts > self.max_retries:
                # Give up: park the failed records and move past the batch.
                # Records after the first failure that the handler reported as
                # fine were already processed (handlers must be idempotent).
                self._dead_letter(failed)
                self._attempts.pop((partition, retry_from), None)
                new_offset = records[-1].offset + 1
            else:
                self.stats.retries += 1
                self._attempts[(partition, retry_from)] = attempts
                new_offset = retry_from
        self.broker.commit(self.group, self.topic, partition, new_offset)
        return new_offset - start

    def poll(self) -> int:
        """One round over every partition."""
        return sum(self.poll_partition(p) for p in range(self.broker.partitions(self.topic)))

    def drain(self, max_rounds: int = 10_000) -> None:
        for _ in range(max_rounds):
            if self.lag() == 0:
                return
            self.poll()
        raise RuntimeError(f"{self.function_name} still has lag {self.lag()} after {max_rounds} rounds")
