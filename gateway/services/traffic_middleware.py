"""Admission before Django reads the body, plus Redis lifecycle."""
import asyncio
import json

from .traffic_control import (
    GatewayBusy, close_traffic_control, get_traffic_control, start_traffic_control,
)


class TrafficControlMiddleware:
    def __init__(self, application):
        self.application = application

    async def __call__(self, scope, receive, send):
        if scope["type"] == "lifespan":
            message = await receive()
            try:
                await start_traffic_control()
            except Exception:
                await send({"type": "lifespan.startup.failed",
                            "message": "Traffic control startup failed"})
                return

            async def replay_startup():
                nonlocal message
                if message is not None:
                    first, message = message, None
                    return first
                return await receive()

            try:
                await self.application(scope, replay_startup, send)
            finally:
                await close_traffic_control()
            return

        if scope["type"] != "http" or scope["path"] != "/api/v1/process/":
            return await self.application(scope, receive, send)

        try:
            with get_traffic_control().gateway_slot():
                # Bound memory even for chunked bodies or a false Content-Length.
                body = bytearray()
                try:
                    async with asyncio.timeout(5.0):
                        while True:
                            message = await receive()
                            if message["type"] == "http.disconnect":
                                return
                            body.extend(message.get("body", b""))
                            if len(body) > 64 * 1024:
                                return await self.reject(send, 413, "Payload too large")
                            if not message.get("more_body", False):
                                break
                except TimeoutError:
                    return await self.reject(send, 408, "Request body timeout")

                delivered = False
                async def replay_body():
                    nonlocal delivered
                    if not delivered:
                        delivered = True
                        return {"type": "http.request", "body": bytes(body), "more_body": False}
                    return await receive()

                await self.application(scope, replay_body, send)
        except GatewayBusy:
            await self.reject(send, 503, "Gateway busy", retry=True)

    @staticmethod
    async def reject(send, status, error, retry=False):
        body = json.dumps({"error": error}).encode()
        headers = [(b"content-type", b"application/json"),
                   (b"content-length", str(len(body)).encode())]
        if retry:
            headers.append((b"retry-after", b"1"))
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body})
