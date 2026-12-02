"""Small per-worker telemetry registry and JSON log formatter."""
import json
import logging
import threading
from contextvars import ContextVar
from datetime import datetime, timezone

_context = ContextVar("gateway_observation", default=None)
BUCKETS_MS = (100, 500, 1000, 2500, 5000, 10000, 15000, 30000)


def update_context(**values):
    context = _context.get()
    if context is not None:
        context.update(values)


class JsonFormatter(logging.Formatter):
    def format(self, record):
        data = {
            "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "level": record.levelname,
            "event": record.getMessage(),
            "logger": record.name,
        }
        context = _context.get()
        if context:
            data.update(context)
        data.update(getattr(record, "fields", {}))
        if record.exc_info:
            # Class only: exception messages/tracebacks can contain credentials.
            data["exception_type"] = record.exc_info[0].__name__
        return json.dumps(data)


class Metrics:
    def __init__(self):
        self.lock = threading.Lock()
        self.in_flight = 0
        self.providers = {}

    def started(self):
        with self.lock:
            self.in_flight += 1

    def finished(self, provider, status, duration_ms):
        provider = provider if provider in ("A", "B", "C") else "none"
        with self.lock:
            self.in_flight -= 1
            row = self.providers.setdefault(provider, {
                "requests": 0, "errors": 0, "status_counts": {},
                "duration_ms_sum": 0.0,
                "latency_buckets_ms": {str(b): 0 for b in BUCKETS_MS} | {"+Inf": 0},
            })
            row["requests"] += 1
            row["errors"] += int(status >= 400)
            row["status_counts"][str(status)] = row["status_counts"].get(str(status), 0) + 1
            row["duration_ms_sum"] += duration_ms
            for bound in BUCKETS_MS:
                if duration_ms <= bound:
                    row["latency_buckets_ms"][str(bound)] += 1
            row["latency_buckets_ms"]["+Inf"] += 1

    def snapshot(self):
        with self.lock:
            providers = json.loads(json.dumps(self.providers))
            in_flight = self.in_flight
        for row in providers.values():
            row["duration_ms_avg"] = round(row["duration_ms_sum"] / row["requests"], 3)
        return {
            "scope": "current worker since startup", "in_flight": in_flight,
            "requests_total": sum(p["requests"] for p in providers.values()),
            "errors_total": sum(p["errors"] for p in providers.values()),
            "by_provider": providers,
        }


metrics = Metrics()
