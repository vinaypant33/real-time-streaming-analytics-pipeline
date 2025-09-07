"""Lambda handlers. Each module exposes ``make_handler(...)`` that returns a
function with the AWS signature ``handler(event, context)``.

Dependencies (where to write output) are injected through the factory, the
same way a deployed function would build them once at module import time.
"""
