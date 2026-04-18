"""Wire the stream, the Lambda-style functions and the metrics store together.

    tracker --> events.raw --[validate]--> events.clean --[aggregate]--> metrics store
                                     \\--> events.invalid --[deadletter]--> dead_letters
    any function that exhausts its retries --> events.dlq
"""
from . import alerts
from .events import encode
from .handlers import aggregate, deadletter, validate
from .lambda_runtime import EventSourceMapping
from .store import MetricsStore
from .stream import Broker

RAW, CLEAN, INVALID, DLQ = "events.raw", "events.clean", "events.invalid", "events.dlq"


class Pipeline:
    def __init__(self, store: MetricsStore, partitions: int = 4, window_s: int = 60,
                 allowed_lateness_s: int = 30, batch_size: int = 100, on_finalized=alerts.on_finalized):
        self.store = store
        self.window_s = window_s
        self.broker = Broker()
        for topic, n in ((RAW, partitions), (CLEAN, partitions), (INVALID, 1), (DLQ, 1)):
            self.broker.create_topic(topic, n)

        outputs = {"clean": CLEAN, "invalid": INVALID}

        def sink(stream, key, payload):
            self.broker.produce(outputs[stream], key, payload)

        self.mappings = [
            EventSourceMapping(self.broker, RAW, validate.make_handler(sink), "validate-events",
                               batch_size=batch_size, dlq_topic=DLQ),
            EventSourceMapping(self.broker, CLEAN,
                               aggregate.make_handler(store, window_s, allowed_lateness_s, on_finalized),
                               "aggregate-metrics", batch_size=batch_size, dlq_topic=DLQ),
            EventSourceMapping(self.broker, INVALID, deadletter.make_handler(store), "store-dead-letters",
                               batch_size=batch_size, dlq_topic=DLQ),
        ]

    def ingest(self, event: dict) -> None:
        key = str(event.get("user_id") or "unknown")
        self.broker.produce(RAW, key, encode(event))

    def pump(self) -> int:
        """One polling round over every function; returns records checkpointed."""
        return sum(m.poll() for m in self.mappings)

    def drain(self) -> None:
        while any(m.lag() for m in self.mappings):
            self.pump()

    def status(self) -> dict:
        return {m.function_name: {"lag": m.lag(), "invocations": m.stats.invocations,
                                  "retries": m.stats.retries, "errors": m.stats.errors,
                                  "sent_to_dlq": m.stats.sent_to_dlq}
                for m in self.mappings} | {"dlq_size": self.broker.size(DLQ)}


def run(events, store: MetricsStore, **kw) -> Pipeline:
    """Push a finite stream of events through the pipeline and drain it."""
    p = Pipeline(store, **kw)
    for i, e in enumerate(events, 1):
        p.ingest(e)
        if i % 500 == 0:
            p.pump()
    p.drain()
    return p
