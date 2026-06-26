"""Kafka adapter. UNTESTED: no Kafka broker or kafka-python is available where
this project was built. It shows how the local pieces map onto Kafka and is
kept small on purpose.

* ``KafkaSink`` replaces the validate handler's ``sink`` (produce to Kafka).
* ``consume_into`` plays the role of ``EventSourceMapping``: it polls a topic,
  wraps each poll into the Kinesis-shaped event the handlers expect, and only
  commits offsets once the handler succeeded (at-least-once, like locally).

    pip install kafka-python
"""
from ..lambda_runtime import Context, kinesis_event
from ..stream import Record


class KafkaSink:
    def __init__(self, bootstrap_servers: str, topics: dict):
        from kafka import KafkaProducer  # noqa: import only when used

        self.producer = KafkaProducer(bootstrap_servers=bootstrap_servers, acks="all", linger_ms=5)
        self.topics = topics  # e.g. {"clean": "events.clean", "invalid": "events.invalid"}

    def __call__(self, stream: str, key: str, payload: bytes) -> None:
        self.producer.send(self.topics[stream], key=key.encode(), value=payload)

    def flush(self) -> None:
        self.producer.flush()


def consume_into(handler, topic: str, bootstrap_servers: str, group_id: str, max_records: int = 100):
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(topic, bootstrap_servers=bootstrap_servers, group_id=group_id,
                             enable_auto_commit=False, auto_offset_reset="earliest")
    while True:
        polled = consumer.poll(timeout_ms=1000, max_records=max_records)
        for tp, messages in polled.items():
            records = [Record(topic, tp.partition, m.offset, (m.key or b"").decode(), m.value, m.timestamp)
                       for m in messages]
            result = handler(kinesis_event(records, topic), Context(group_id)) or {}
            failures = result.get("batchItemFailures", [])
            if failures:
                first = min(int(f["itemIdentifier"]) for f in failures)
                consumer.seek(tp, first)  # retry from the first failure on the next poll
            else:
                consumer.commit()
