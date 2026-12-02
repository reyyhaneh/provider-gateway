"""One metadata insert per completed, valid processing request."""
import logging
import time

from django.db import DatabaseError

logger = logging.getLogger(__name__)


async def save_request_record(record, *, started_at, response=None, error=""):
    record.duration_ms = max(0, round((time.perf_counter() - started_at) * 1000))
    if response is not None:
        record.status_code = response.status_code
        record.response_bytes = len(response.content)
    record.error = error[:255]
    try:
        await record.asave(force_insert=True)
    except DatabaseError:
        # Do not turn a completed provider operation into a retryable failure.
        logger.exception("request_record_save_failed request_id=%s", record.request_id)
