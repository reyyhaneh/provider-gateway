"""Observe the API before body reads, admission and Django validation."""
import asyncio
import logging
import time
import uuid

from .observability import _context, metrics

logger = logging.getLogger("gateway.requests")


class ObservabilityMiddleware:
    def __init__(self, application):
        self.application = application

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] != "/api/v1/process/":
            return await self.application(scope, receive, send)

        request_id = str(uuid.uuid4())
        scope["gateway_request_id"] = request_id
        fields = {"request_id": request_id, "method": scope["method"],
                  "path": "/api/v1/process/", "provider": None,
                  "upstream_status_code": None, "upstream_request_id": ""}
        token = _context.set(fields)
        started = time.perf_counter()
        status = 500
        response_started = False
        metrics.started()

        async def observed_send(message):
            nonlocal status, response_started
            if message["type"] == "http.response.start":
                response_started = True
                status = message["status"]
                message = dict(message)
                headers = [(k, v) for k, v in message.get("headers", [])
                           if k.lower() != b"x-request-id"]
                headers.append((b"x-request-id", request_id.encode()))
                message["headers"] = headers
            await send(message)

        async def observed_receive():
            nonlocal status
            message = await receive()
            if message["type"] == "http.disconnect" and not response_started:
                status = 499
                fields["error"] = "Client disconnected"
            return message

        try:
            await self.application(scope, observed_receive, observed_send)
        except asyncio.CancelledError:
            status = 499
            fields["error"] = "Request cancelled"
            raise
        except Exception:
            fields["error"] = "Internal gateway error"
            raise
        finally:
            try:
                elapsed = round((time.perf_counter() - started) * 1000, 3)
                metrics.finished(fields["provider"], status, elapsed)
                if status >= 400 and not fields.get("error"):
                    fields["error"] = f"HTTP {status}"
                logger.info("request_completed", extra={"fields": {
                    "status_code": status, "duration_ms": elapsed,
                }})
            finally:
                _context.reset(token)
