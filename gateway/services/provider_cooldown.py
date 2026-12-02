"""Parse Retry-After without retrying a processing POST."""
import math
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime


def retry_after_seconds(value: str | None, *, now=None) -> int:
    if value is None:
        return 1
    value = value.strip()
    if value.isascii() and value.isdigit():
        # Redis expiry must fit an integer; reject unreasonable input safely.
        try:
            seconds = int(value)
            return seconds if seconds <= 2147483647 else 1
        except ValueError:
            return 1
    try:
        deadline = parsedate_to_datetime(value)
        if deadline.tzinfo is None:
            return 1
        current = now or datetime.now(timezone.utc)
        seconds = max(0, math.ceil((deadline - current).total_seconds()))
        return seconds if seconds <= 2147483647 else 1
    except (ValueError, TypeError, OverflowError):
        return 1


class ProvidersCoolingDown(Exception):
    def __init__(self, retry_after):
        self.retry_after = retry_after
        super().__init__("Providers cooling down")
