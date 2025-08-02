"""An in-process, partitioned, append-only log standing in for Kafka / Kinesis.

It keeps the parts of the real thing that matter to the processing code:

* a topic has N partitions (Kafka partitions / Kinesis shards);
* records with the same key always land on the same partition, so per-key
  order is preserved;
* every record gets a monotonically increasing offset (sequence number);
* consumer groups commit offsets, and a restarted consumer resumes from its
  last commit, so delivery is at-least-once.

Retention, replication and network I/O are out of scope. The broker is
thread-safe so a producer thread and consumer threads can share it.
"""
import threading
import time
import zlib
from dataclasses import dataclass


@dataclass(frozen=True)
class Record:
    topic: str
    partition: int
    offset: int
    key: str
    value: bytes
    timestamp_ms: int


class UnknownTopic(KeyError):
    pass


def partition_for(key: str, partitions: int) -> int:
    """Stable key -> partition mapping (crc32, like a murmur2 hash in Kafka)."""
    return zlib.crc32(key.encode()) % partitions


class Broker:
    def __init__(self):
        self._topics = {}
        self._committed = {}
        self._lock = threading.Lock()

    def create_topic(self, name: str, partitions: int = 1) -> None:
        if partitions < 1:
            raise ValueError("a topic needs at least one partition")
        with self._lock:
            self._topics.setdefault(name, [[] for _ in range(partitions)])

    def topics(self) -> dict:
        with self._lock:
            return {name: len(parts) for name, parts in self._topics.items()}

    def partitions(self, topic: str) -> int:
        return len(self._log(topic))

    def _log(self, topic: str) -> list:
        try:
            return self._topics[topic]
        except KeyError:
            raise UnknownTopic(topic) from None

    def produce(self, topic: str, key: str, value: bytes, timestamp_ms: int = None) -> Record:
        with self._lock:
            log = self._log(topic)
            p = partition_for(key, len(log))
            ts = int(time.time() * 1000) if timestamp_ms is None else timestamp_ms
            record = Record(topic, p, len(log[p]), key, value, ts)
            log[p].append(record)
            return record

    def fetch(self, topic: str, partition: int, offset: int, max_records: int = 500) -> list:
        with self._lock:
            return self._log(topic)[partition][offset:offset + max_records]

    def end_offset(self, topic: str, partition: int) -> int:
        with self._lock:
            return len(self._log(topic)[partition])

    def commit(self, group: str, topic: str, partition: int, offset: int) -> None:
        """Record that ``group`` has processed everything before ``offset``."""
        with self._lock:
            key = (group, topic, partition)
            if offset < self._committed.get(key, 0):
                raise ValueError(f"commit would move {key} backwards")
            self._committed[key] = offset

    def committed(self, group: str, topic: str, partition: int) -> int:
        with self._lock:
            return self._committed.get((group, topic, partition), 0)

    def lag(self, group: str, topic: str) -> int:
        """Records not yet committed by ``group``, summed over partitions."""
        return sum(self.end_offset(topic, p) - self.committed(group, topic, p)
                   for p in range(self.partitions(topic)))

    def size(self, topic: str) -> int:
        return sum(self.end_offset(topic, p) for p in range(self.partitions(topic)))
