"""Kinesis + Lambda adapter. UNTESTED: written against the boto3 API but never
run against AWS (no account or credentials were used for this project).

On AWS the local ``EventSourceMapping`` is replaced by Lambda's own Kinesis
trigger (see ``deploy/template.yaml``), so the handlers run unchanged. What
changes is where they write:

* ``KinesisSink`` - the validate function's output streams;
* the metrics store would move from SQLite to DynamoDB (conditional writes on
  ``event_id`` give the same de-duplication as ``processed_events``). That
  port is not written yet.

    pip install boto3
"""
import os


class KinesisSink:
    def __init__(self, streams: dict, region: str = None):
        import boto3

        self.client = boto3.client("kinesis", region_name=region or os.environ.get("AWS_REGION"))
        self.streams = streams  # e.g. {"clean": "events-clean", "invalid": "events-invalid"}

    def __call__(self, stream: str, key: str, payload: bytes) -> None:
        self.client.put_record(StreamName=self.streams[stream], PartitionKey=key, Data=payload)


def put_events(stream_name: str, events, region: str = None, batch: int = 500) -> int:
    """Send events with PutRecords (500 per call). Returns failed record count."""
    import boto3

    from ..events import encode

    client = boto3.client("kinesis", region_name=region)
    failed, buf = 0, []
    for e in events:
        buf.append({"Data": encode(e), "PartitionKey": str(e.get("user_id") or "unknown")})
        if len(buf) == batch:
            failed += client.put_records(StreamName=stream_name, Records=buf)["FailedRecordCount"]
            buf = []
    if buf:
        failed += client.put_records(StreamName=stream_name, Records=buf)["FailedRecordCount"]
    return failed


def validate_handler(event, context):
    """Entry point for the deployed validate function (template.yaml)."""
    from ..handlers import validate

    global _validate
    if "_validate" not in globals():
        sink = KinesisSink({"clean": os.environ["CLEAN_STREAM"], "invalid": os.environ["INVALID_STREAM"]})
        _validate = validate.make_handler(sink)
    return _validate(event, context)
