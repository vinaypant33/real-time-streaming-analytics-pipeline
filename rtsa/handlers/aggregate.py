"""Stage 2: windowed aggregation of clean events into the metrics store.

The function keeps no state in memory between invocations (a Lambda container
can be recycled at any time): the per-partition watermark lives in the store's
``state`` table and is read and written in the same transaction as the window
counters. A retried batch therefore either fully applied before or not at all,
and duplicate event ids are skipped either way.
"""
import json

from ..lambda_runtime import decode_record
from ..windows import LATE, TOO_LATE, Watermark, window_start

STATE_PREFIX = "source_max_ms:"


def _load_watermark(store, conn, allowed_lateness_s: int) -> Watermark:
    wm = Watermark(allowed_lateness_s)
    for row in conn.execute("SELECT key, value FROM state WHERE key LIKE ?", (STATE_PREFIX + "%",)):
        wm.source_max_ms[row[0][len(STATE_PREFIX):]] = row[1]
    return wm


def make_handler(store, window_s: int = 60, allowed_lateness_s: int = 30, on_finalized=None):
    """``on_finalized(store, window_ms_list)`` runs after windows become final."""

    def handler(event, context):
        result = {"batchItemFailures": [], "processed": 0, "duplicates": 0, "late": 0, "too_late": 0}
        with store.transaction() as conn:
            wm = _load_watermark(store, conn, allowed_lateness_s)
            for record in event["Records"]:
                source = record["eventID"].split(":")[0]
                e = json.loads(decode_record(record))
                w = window_start(e["epoch_ms"], window_s)
                status = wm.classify(e["epoch_ms"], window_s, source)
                if not store.claim_event(conn, e["event_id"], w):
                    result["duplicates"] += 1
                    continue
                if status == TOO_LATE:
                    store.record_too_late(conn, e["event_id"], w, e["epoch_ms"])
                    result["too_late"] += 1
                    continue
                store.add_to_window(conn, w, e["region"], e["event_type"], e["amount"], e["user_id"],
                                    late=status == LATE)
                result["late"] += status == LATE
                result["processed"] += 1
                wm.observe(e["epoch_ms"], source)
            for source, value in wm.source_max_ms.items():
                store.set_state(conn, STATE_PREFIX + source, value)
            finalized = store.finalize_until(conn, wm.value_ms, window_s) if wm.value_ms is not None else []
        if finalized and on_finalized is not None:
            on_finalized(store, finalized)
        result["finalized"] = finalized
        return result

    return handler
