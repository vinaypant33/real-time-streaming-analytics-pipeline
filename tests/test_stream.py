import json

import pytest

from rtsa.lambda_runtime import EventSourceMapping, decode_record, kinesis_event
from rtsa.stream import Broker, UnknownTopic, partition_for


@pytest.fixture()
def broker():
    b = Broker()
    b.create_topic("in", 3)
    b.create_topic("dlq", 1)
    return b


def test_same_key_same_partition_in_order(broker):
    for i in range(30):
        broker.produce("in", "user-1", str(i).encode())
    p = partition_for("user-1", 3)
    values = [int(r.value) for r in broker.fetch("in", p, 0, 100)]
    assert values == list(range(30))
    assert broker.size("in") == 30


def test_offsets_are_contiguous_per_partition(broker):
    for i in range(50):
        broker.produce("in", f"k{i}", b"x")
    for p in range(3):
        offsets = [r.offset for r in broker.fetch("in", p, 0, 1000)]
        assert offsets == list(range(len(offsets)))


def test_commit_cannot_move_backwards(broker):
    broker.commit("g", "in", 0, 5)
    with pytest.raises(ValueError):
        broker.commit("g", "in", 0, 4)


def test_unknown_topic(broker):
    with pytest.raises(UnknownTopic):
        broker.produce("nope", "k", b"x")


def test_kinesis_event_round_trip(broker):
    rec = broker.produce("in", "k", b'{"a": 1}')
    event = kinesis_event([rec], "in")
    r = event["Records"][0]
    assert r["eventSource"] == "aws:kinesis"
    assert r["eventID"] == f"shardId-{rec.partition:012d}:{rec.offset}"
    assert json.loads(decode_record(r)) == {"a": 1}


def _fill(broker, n=40):
    for i in range(n):
        broker.produce("in", f"k{i % 7}", json.dumps({"i": i}).encode())


def test_mapping_processes_everything_once(broker):
    _fill(broker)
    seen = []

    def handler(event, context):
        seen.extend(json.loads(decode_record(r))["i"] for r in event["Records"])

    m = EventSourceMapping(broker, "in", handler, "f", batch_size=5)
    m.drain()
    assert sorted(seen) == list(range(40))
    assert m.lag() == 0


def test_partial_failure_retries_from_first_failed_record(broker):
    _fill(broker)
    calls = {"n": 0}
    seen = []

    def handler(event, context):
        failures = []
        for r in event["Records"]:
            i = json.loads(decode_record(r))["i"]
            if i == 11 and calls["n"] == 0:
                calls["n"] += 1
                failures.append({"itemIdentifier": r["kinesis"]["sequenceNumber"]})
            else:
                seen.append(i)
        return {"batchItemFailures": failures}

    m = EventSourceMapping(broker, "in", handler, "f", batch_size=10, dlq_topic="dlq")
    m.drain()
    assert set(seen) == set(range(40))
    assert m.stats.retries == 1
    assert broker.size("dlq") == 0


def test_poison_record_goes_to_dlq_after_retries(broker):
    _fill(broker)
    seen = set()

    def handler(event, context):
        failures = []
        for r in event["Records"]:
            i = json.loads(decode_record(r))["i"]
            if i == 3:
                failures.append({"itemIdentifier": r["kinesis"]["sequenceNumber"]})
            else:
                seen.add(i)
        return {"batchItemFailures": failures}

    m = EventSourceMapping(broker, "in", handler, "f", batch_size=10, max_retries=2, dlq_topic="dlq")
    m.drain()
    assert seen == set(range(40)) - {3}
    assert m.stats.retries == 2
    dead = broker.fetch("dlq", 0, 0)
    assert [json.loads(r.value)["i"] for r in dead] == [3]


def test_exception_retries_whole_batch(broker):
    _fill(broker, 10)
    attempts = {"n": 0}

    def handler(event, context):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise RuntimeError("cold start timeout")

    m = EventSourceMapping(broker, "in", handler, "f", batch_size=100)
    m.drain()
    assert m.stats.errors == 1 and m.stats.retries == 1
    assert m.stats.sent_to_dlq == 0
