import asyncio

import httpx
import pytest

from gateway.services import http_client

from gateway.services.connection_pool import ProviderPoolMiddleware
from gateway.services.provider_router import Provider, call_provider


def test_pool_reuses_connections_and_closes_on_shutdown(monkeypatch):
    real_client = httpx.AsyncClient

    def small_pool(**kwargs):
        kwargs["limits"] = httpx.Limits(max_connections=2, max_keepalive_connections=2)
        return real_client(**kwargs)

    monkeypatch.setattr(http_client.httpx, "AsyncClient", small_pool)

    async def scenario():
        connections = 0
        active = 0
        peak = 0
        handlers = set()

        async def handle(reader, writer):
            nonlocal connections, active, peak
            handlers.add(asyncio.current_task())
            connections += 1
            try:
                while True:
                    header = await reader.readuntil(b"\r\n\r\n")
                    length = next(int(line.split(b":", 1)[1]) for line in header.split(b"\r\n") if line.lower().startswith(b"content-length:"))
                    await reader.readexactly(length)
                    active += 1
                    peak = max(peak, active)
                    await asyncio.sleep(0.02)
                    active -= 1
                    writer.write(b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\nContent-Type: application/json\r\n\r\n{}')
                    await writer.drain()
            except asyncio.IncompleteReadError:
                pass
            finally:
                writer.close()
                await writer.wait_closed()
                handlers.discard(asyncio.current_task())

        async def downstream(scope, receive, send):
            raise AssertionError("Lifespan must not reach Django")

        messages = asyncio.Queue()
        events = asyncio.Queue()
        state = {}
        app = ProviderPoolMiddleware(downstream)
        async with await asyncio.start_server(handle, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            task = asyncio.create_task(app({"type": "lifespan", "state": state}, messages.get, events.put))
            await messages.put({"type": "lifespan.startup"})
            assert await events.get() == {"type": "lifespan.startup.complete"}
            client = http_client.get_http_client()
            provider = Provider("test", f"http://127.0.0.1:{port}/process")
            try:
                # Sequential requests must reuse a single TCP connection.
                for _ in range(3):
                    assert (await call_provider(provider, {"message": "hello"}, client=client)).status_code == 200
                assert connections == 1
                # Six concurrent requests must share at most two sockets.
                responses = await asyncio.gather(*(call_provider(provider, {}, client=client) for _ in range(6)))
                assert all(r.status_code == 200 for r in responses)
                assert connections == 2
                assert peak == 2
            finally:
                await messages.put({"type": "lifespan.shutdown"})
                assert await events.get() == {"type": "lifespan.shutdown.complete"}
                await task
                assert client.is_closed
                with pytest.raises(RuntimeError, match="not initialized"):
                    http_client.get_http_client()
                if handlers:
                    await asyncio.gather(*tuple(handlers))

    asyncio.run(asyncio.wait_for(scenario(), timeout=10))


def test_pool_reports_startup_failure(monkeypatch):
    def fail_start(**kwargs):
        raise RuntimeError("Client startup failed")

    monkeypatch.setattr(http_client.httpx, "AsyncClient", fail_start)

    async def scenario():
        events = []

        async def receive():
            return {"type": "lifespan.startup"}

        async def send(message):
            events.append(message)

        await ProviderPoolMiddleware(None)({"type": "lifespan", "state": {}}, receive, send)
        assert events[0]["type"] == "lifespan.startup.failed"

    asyncio.run(scenario())


def test_http_client_lifecycle_guards_and_restart():
    async def scenario():
        with pytest.raises(RuntimeError, match="not initialized"):
            http_client.get_http_client()
        await http_client.close_http_client()
        http_client.start_http_client()
        client = http_client.get_http_client()
        try:
            assert http_client.get_http_client() is client
            with pytest.raises(RuntimeError, match="already started"):
                http_client.start_http_client()
        finally:
            await http_client.close_http_client()
        assert client.is_closed
        await http_client.close_http_client()
        http_client.start_http_client()
        try:
            assert http_client.get_http_client() is not client
        finally:
            await http_client.close_http_client()

    asyncio.run(scenario())
