import itertools
import os
from dataclasses import dataclass

import httpx

from .provider_cooldown import ProvidersCoolingDown


@dataclass(frozen=True)
class Provider:
    name: str
    url: str


PROVIDERS = (
    Provider("A", os.environ["PROVIDER_A_URL"]),
    Provider("B", os.environ["PROVIDER_B_URL"]),
    Provider("C", os.environ["PROVIDER_C_URL"]),
)

_counter = itertools.count()


def select_provider() -> Provider:
    index = next(_counter) % len(PROVIDERS)
    return PROVIDERS[index]


async def select_available_provider(controller) -> Provider:
    remaining = await controller.cooldowns([p.name for p in PROVIDERS])
    eligible = tuple(p for p in PROVIDERS if remaining[p.name] == 0)
    if not eligible:
        wait_ms = min(remaining.values())
        raise ProvidersCoolingDown(max(1, (wait_ms + 999) // 1000))
    return eligible[next(_counter) % len(eligible)]


async def call_provider(
    provider: Provider,
    payload: dict,
    *,
    client: httpx.AsyncClient,
    request_id: str | None = None,
) -> httpx.Response:
    # The ASGI lifespan owns this client; requests must not close it.
    headers = {"X-Request-ID": request_id} if request_id else {}
    return await client.post(provider.url, json=payload, headers=headers)
