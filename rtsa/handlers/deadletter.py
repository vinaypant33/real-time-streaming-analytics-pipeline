"""Stage 2b: persist invalid events so they can be inspected and replayed."""
import json

from ..lambda_runtime import decode_record


def make_handler(store):

    def handler(event, context):
        for record in event["Records"]:
            payload = json.loads(decode_record(record))
            store.add_dead_letter(payload["reason"], payload.get("source"), payload.get("raw"))
        return {"batchItemFailures": []}

    return handler
