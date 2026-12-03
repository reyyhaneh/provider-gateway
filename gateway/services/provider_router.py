import itertools
import os
from dataclasses import dataclass
from contextlib import AsyncExitStack, asynccontextmanager

import httpx

from .provider_cooldown import ProvidersCoolingDown
from .traffic_control import GatewayAtCapacity, GatewayBusy, ProviderRateLimited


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


@asynccontextmanager
async def admit_available_provider(controller, preferred: Provider):
    """Reserve one provider before sending; never retry an upstream operation."""
    start = next(i for i, provider in enumerate(PROVIDERS) if provider.name == preferred.name)
    candidates = (preferred,) + PROVIDERS[start + 1:] + PROVIDERS[:start]
    busy = False
    rate_limited = False
    cooldown_waits = []
    async with AsyncExitStack() as stack:
        for candidate in candidates:
            try:
                # Admission checks and reserves capacity atomically in Redis.
                await stack.enter_async_context(controller.admit(candidate.name))
            except GatewayAtCapacity:
                raise  # Shared gateway exhaustion cannot be fixed by switching.
            except GatewayBusy:
                busy = True
            except ProviderRateLimited:
                rate_limited = True
            except ProvidersCoolingDown as exc:
                cooldown_waits.append(exc.retry_after)
            else:
                # Keep the reservation until the caller finishes or raises.
                # Exceptions from the POST are outside the admission catches.
                yield candidate
                return

        # Mixed failures use a stable priority: capacity, rate, then cooldown.
        if busy:
            raise GatewayBusy
        if rate_limited:
            raise ProviderRateLimited("All eligible providers are rate limited")
        raise ProvidersCoolingDown(min(cooldown_waits))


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
