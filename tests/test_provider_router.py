import itertools

from gateway.services import provider_router


def test_round_robin(monkeypatch):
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


def test_call_provider_uses_injected_client():
    import asyncio
    import json

    import httpx

    async def scenario():
        payload = {"message": "hello"}
        provider = provider_router.Provider("mock", "https://mock.example/v1/process")

        def respond(request):
            assert request.method == "POST"
            assert str(request.url) == provider.url
            assert json.loads(request.content) == payload
            return httpx.Response(201, json={"received": payload})

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            response = await provider_router.call_provider(provider, payload, client=client)
            assert response.status_code == 201
            assert response.json() == {"received": payload}
            assert not client.is_closed

    asyncio.run(scenario())
