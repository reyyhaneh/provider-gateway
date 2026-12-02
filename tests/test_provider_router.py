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