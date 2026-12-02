import itertools
import os
from dataclasses import dataclass

import httpx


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


async def call_provider(
    provider: Provider,
    payload: dict,
    *,
    client: httpx.AsyncClient,
) -> httpx.Response:
    # The ASGI lifespan owns this client; requests must not close it.
    return await client.post(provider.url, json=payload)
