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
) -> httpx.Response:
    timeout = httpx.Timeout(
        12.0,
        connect=3.0,
    )

    async with httpx.AsyncClient(
        timeout=timeout,
    ) as client:
        response = await client.post(
            provider.url,
            json=payload,
        )

    return response
