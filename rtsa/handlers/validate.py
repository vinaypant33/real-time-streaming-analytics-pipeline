"""Stage 1: decode, validate and normalize raw tracker events.

Valid events are forwarded to the clean stream keyed by user, invalid ones to
the dead-letter stream with the reason attached, so nothing is dropped
silently. Validation failures are data problems, not handler failures: the
batch still succeeds, and only an error while *writing* output is reported
back as a batch item failure (which the event source mapping retries).
"""
import datetime as dt
import json

from ..lambda_runtime import decode_record

EVENT_TYPES = {"page_view", "add_to_cart", "checkout", "purchase"}
REQUIRED = ("event_id", "event_type", "user_id", "region", "ts")


def parse_ts(value) -> dt.datetime:
    """ISO-8601 with a trailing Z or an offset; always returns UTC."""
    if not isinstance(value, str):
        raise ValueError("ts must be a string")
    t = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError("ts must carry a timezone")
    return t.astimezone(dt.timezone.utc)


def validate(raw: bytes):
    """Return ``(event, None)`` for a good event or ``(None, reason)``."""
    try:
        event = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return None, "not_json"
    if not isinstance(event, dict):
        return None, "not_object"
    missing = [f for f in REQUIRED if not event.get(f)]
    if missing:
        return None, "missing:" + ",".join(missing)
    if event["event_type"] not in EVENT_TYPES:
        return None, "unknown_event_type"
    try:
        ts = parse_ts(event["ts"])
    except ValueError:
        return None, "bad_ts"
    amount = event.get("amount")
    if event["event_type"] == "purchase":
        if not isinstance(amount, (int, float)) or amount < 0:
            return None, "bad_amount"
    clean = {
        "event_id": str(event["event_id"]),
        "event_type": event["event_type"],
        "user_id": str(event["user_id"]),
        "region": str(event["region"]),
        "device": event.get("device", "unknown"),
        "epoch_ms": int(ts.timestamp() * 1000),
        "amount": float(amount) if event["event_type"] == "purchase" else 0.0,
    }
    return clean, None


def make_handler(sink):
    """``sink(stream, key, payload_bytes)`` writes to an output stream."""

    def handler(event, context):
        failures = []
        for record in event["Records"]:
            seq = record["kinesis"]["sequenceNumber"]
            raw = decode_record(record)
            clean, reason = validate(raw)
            try:
                if clean is not None:
                    sink("clean", clean["user_id"], json.dumps(clean).encode())
                else:
                    payload = {"reason": reason, "raw": raw.decode("utf-8", "replace"),
                               "source": record["eventID"]}
                    sink("invalid", record["kinesis"]["partitionKey"], json.dumps(payload).encode())
            except Exception:
                failures.append({"itemIdentifier": seq})
        return {"batchItemFailures": failures}

    return handler
