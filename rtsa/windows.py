"""Event-time tumbling windows with a watermark.

Windows are assigned by *event* time, not arrival time, so a burst of late
events lands in the minute it belongs to. The watermark is the newest event
time seen minus the allowed lateness; a window is final once its end is at or
behind the watermark. Events for a final window are "too late": they are
counted separately instead of silently changing a number a dashboard already
showed.
"""
from dataclasses import dataclass

ON_TIME = "on_time"
LATE = "late"          # behind the newest event, but its window is still open
TOO_LATE = "too_late"  # its window is already final


def window_start(epoch_ms: int, size_s: int) -> int:
    size_ms = size_s * 1000
    return epoch_ms - epoch_ms % size_ms


@dataclass
class Watermark:
    allowed_lateness_s: int
    max_event_ms: int = None

    @property
    def value_ms(self):
        if self.max_event_ms is None:
            return None
        return self.max_event_ms - self.allowed_lateness_s * 1000

    def observe(self, epoch_ms: int) -> None:
        if self.max_event_ms is None or epoch_ms > self.max_event_ms:
            self.max_event_ms = epoch_ms

    def classify(self, epoch_ms: int, size_s: int) -> str:
        wm = self.value_ms
        if wm is None or self.max_event_ms is None:
            return ON_TIME
        if window_start(epoch_ms, size_s) + size_s * 1000 <= wm:
            return TOO_LATE
        if epoch_ms < self.max_event_ms:
            return LATE
        return ON_TIME

    def is_final(self, start_ms: int, size_s: int) -> bool:
        wm = self.value_ms
        return wm is not None and start_ms + size_s * 1000 <= wm
