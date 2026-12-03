"""Fail-closed, shared provider quotas plus bounded local admission."""
import asyncio
import logging
import os
import uuid
from contextlib import asynccontextmanager, contextmanager

import redis.asyncio as redis
from redis.exceptions import RedisError

from .provider_cooldown import ProvidersCoolingDown

logger = logging.getLogger(__name__)

# All keys share a Redis hash tag. Redis time avoids worker clock skew.
# A rolling one-second window prevents bursts at fixed-window boundaries.
ADMIT_SCRIPT = """
if redis.call('PTTL', KEYS[4]) > 0 then return 3 end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
for i = 1, 2 do redis.call('ZREMRANGEBYSCORE', KEYS[i], '-inf', now) end
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now - 1000)
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[1]) then return 4 end
if redis.call('ZCARD', KEYS[2]) >= tonumber(ARGV[2]) then return 1 end
if redis.call('ZCARD', KEYS[3]) >= tonumber(ARGV[3]) then return 2 end
for i = 1, 2 do
    redis.call('ZADD', KEYS[i], now + tonumber(ARGV[4]), ARGV[5])
    redis.call('PEXPIRE', KEYS[i], tonumber(ARGV[4]) + 1000)
end
redis.call('ZADD', KEYS[3], now, ARGV[5])
redis.call('PEXPIRE', KEYS[3], 2000)
return 0
"""
RELEASE_SCRIPT = """
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
return 1
"""


COOLDOWN_SCRIPT = """
local remaining = redis.call('PTTL', KEYS[1])
local duration = tonumber(ARGV[1])
if duration > remaining and duration > 0 then
    redis.call('SET', KEYS[1], '1', 'PX', duration)
    return duration
end
return math.max(remaining, 0)
"""
COOLDOWN_STATUS_SCRIPT = """
local result = {}
for i, key in ipairs(KEYS) do
    result[i] = math.max(redis.call('PTTL', key), 0)
end
return result
"""


class GatewayBusy(Exception):
    pass


class GatewayAtCapacity(GatewayBusy):
    """The shared gateway limit is full; another provider cannot help."""


class ProviderRateLimited(Exception):
    pass


class TrafficControlUnavailable(Exception):
    pass


def positive_int(name, default):
    value = int(os.getenv(name, str(default)))
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return value


class TrafficController:
    def __init__(self, redis_client, *, namespace=None):
        self.redis = redis_client
        self.namespace = namespace or os.getenv("TRAFFIC_NAMESPACE", "provider-gateway")
        self.gateway_limit = positive_int("GATEWAY_CONCURRENCY", 50)
        self.provider_limits = {p: positive_int(f"PROVIDER_{p}_CONCURRENCY", n)
                                for p, n in (("A", 2), ("B", 3), ("C", 3))}
        self.rate_limits = {p: positive_int(f"PROVIDER_{p}_RPS", n)
                            for p, n in (("A", 2), ("B", 5), ("C", 5))}
        self.local_active = 0
        # Upstream calls have a 12-second overall deadline. Leases last longer
        # and expire after worker crashes, so abandoned slots are recoverable.
        self.lease_ms = 20000

    @contextmanager
    def gateway_slot(self):
        # No awaits between checking and incrementing: atomic on this event loop.
        # Reject immediately rather than creating an unbounded semaphore queue.
        if self.local_active >= self.gateway_limit:
            raise GatewayBusy
        self.local_active += 1
        try:
            yield
        finally:
            self.local_active -= 1

    def keys(self, provider):
        prefix = f"{{{self.namespace}}}"
        return (f"{prefix}:active:gateway", f"{prefix}:active:{provider}",
                f"{prefix}:rate:{provider}")

    def cooldown_key(self, provider):
        return f"{{{self.namespace}}}:cooldown:{provider}"

    async def cooldowns(self, providers):
        try:
            values = await self.redis.eval(
                COOLDOWN_STATUS_SCRIPT, len(providers),
                *(self.cooldown_key(p) for p in providers),
            )
            return dict(zip(providers, values))
        except RedisError as exc:
            raise TrafficControlUnavailable from exc

    async def record_cooldown(self, provider, seconds):
        try:
            return await self.redis.eval(
                COOLDOWN_SCRIPT, 1, self.cooldown_key(provider), seconds * 1000,
            )
        except RedisError as exc:
            raise TrafficControlUnavailable from exc

    @asynccontextmanager
    async def admit(self, provider_name):
        keys = self.keys(provider_name)
        token = uuid.uuid4().hex
        try:
            result = await self.redis.eval(
                ADMIT_SCRIPT, 4, *keys, self.cooldown_key(provider_name), self.gateway_limit,
                self.provider_limits[provider_name], self.rate_limits[provider_name],
                self.lease_ms, token,
            )
            if result == 3:
                remaining = (await self.cooldowns([provider_name]))[provider_name]
                raise ProvidersCoolingDown(max(1, (remaining + 999) // 1000))
            if result == 4:
                raise GatewayAtCapacity
            if result == 1:
                raise GatewayBusy
            if result == 2:
                raise ProviderRateLimited(provider_name)
            yield
        except RedisError as exc:
            raise TrafficControlUnavailable from exc
        finally:
            # Also attempt removal after a lost Redis response/cancellation:
            # the admission script may have committed before the client knew.
            # Removal is idempotent and never clears another request's lease.
            try:
                await asyncio.shield(self.redis.eval(RELEASE_SCRIPT, 2, *keys[:2], token))
            except RedisError:
                logger.warning("traffic_lease_release_failed", exc_info=True)
                # Fail closed: leases remain counted until their TTL expires.


_controller: TrafficController | None = None


async def start_traffic_control():
    global _controller
    if _controller is not None:
        raise RuntimeError("Traffic controller already started")
    client = redis.from_url(
        os.getenv("REDIS_URL", "redis://redis:6379/0"),
        socket_connect_timeout=0.5, socket_timeout=0.5,
        max_connections=100,
    )
    try:
        controller = TrafficController(client)
        await client.ping()
    except BaseException:
        await client.aclose()
        raise
    _controller = controller


def get_traffic_control():
    if _controller is None:
        raise RuntimeError("Traffic controller not initialized")
    return _controller


async def close_traffic_control():
    global _controller
    if _controller is not None:
        await _controller.redis.aclose()
        _controller = None
