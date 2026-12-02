
import asyncio
import json

import httpx

from gateway.services import provider_router


def test_round_robin_cycles(monkeypatch):
    import itertools

    monkeypatch.setattr(
        provider_router,
        "_counter",
        itertools.count(),
    )

    selected = [
        provider_router.select_provider().name
        for _ in range(6)
    ]

    assert selected == [
        "A", "B", "C", "A", "B", "C"
    ]


def test_provider_call_uses_injected_client():
    received_requests = []

    def handler(request):
        received_requests.append(request)

        return httpx.Response(
            200,
            json={
                "provider": "mock",
                "status": "success",
            },
        )

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(
            transport=transport,
        ) as client:
            provider = provider_router.Provider(
                name="TEST",
                url="http://mock.local/v1/process",
            )

            response = await provider_router.call_provider(
                provider=provider,
                payload={"message": "hello"},
                client=client,
            )

            assert response.status_code == 200
            assert response.json()["status"] == "success"

    asyncio.run(run_test())

    assert len(received_requests) == 1
    assert received_requests[0].method == "POST"
    assert received_requests[0].url.path == "/v1/process"
    assert json.loads(
        received_requests[0].content
    ) == {"message": "hello"}
