"""Event-time tumbling windows with a watermark.

Windows are assigned by *event* time, not arrival time, so a burst of late
events lands in the minute it belongs to. The watermark is the newest event
time seen minus the allowed lateness; a window is final once its end is at or
behind the watermark. Events for a final window are "too late": they are
counted separately instead of silently changing a number a dashboard already
showed.

Partitions are consumed independently, so one partition can be ahead of
another in event time. As in Flink or Beam, each source (partition) tracks its
own newest event time and the watermark follows the *slowest* source; that way
a partition that is a batch behind does not see its events declared too late.
"""
from dataclasses import dataclass, field

ON_TIME = "on_time"
LATE = "late"          # behind the newest event, but its window is still open
TOO_LATE = "too_late"  # its window is already final


def window_start(epoch_ms: int, size_s: int) -> int:
    size_ms = size_s * 1000
    return epoch_ms - epoch_ms % size_ms


@dataclass
class Watermark:
    allowed_lateness_s: int
    source_max_ms: dict = field(default_factory=dict)

    @property
    def value_ms(self):
        if not self.source_max_ms:
            return None
        return min(self.source_max_ms.values()) - self.allowed_lateness_s * 1000

    def observe(self, epoch_ms: int, source: str = "default") -> None:
        if epoch_ms > self.source_max_ms.get(source, epoch_ms - 1):
            self.source_max_ms[source] = epoch_ms

    def classify(self, epoch_ms: int, size_s: int, source: str = "default") -> str:
        wm = self.value_ms
        if wm is not None and window_start(epoch_ms, size_s) + size_s * 1000 <= wm:
            return TOO_LATE
        newest = self.source_max_ms.get(source)
        if newest is not None and epoch_ms < newest:
            return LATE
        return ON_TIME

    def is_final(self, start_ms: int, size_s: int) -> bool:
        wm = self.value_ms
        return wm is not None and start_ms + size_s * 1000 <= wm
