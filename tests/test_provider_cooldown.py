import asyncio
import itertools
import os
import uuid
from datetime import datetime, timezone

import httpx
import pytest
import redis.asyncio as redis

from gateway.services import provider_router as router
from gateway.services.provider_cooldown import ProvidersCoolingDown, retry_after_seconds
from gateway.services.traffic_control import TrafficController, TrafficControlUnavailable


@pytest.mark.parametrize('value,expected', [(None,1), ('bad',1), ('-2',1), ('1.5',1),
    ('0',0), ('12',12), (' 3 ',3), ('9'*5000,1),
    ('Wed, 02 Dec 2026 12:00:05 GMT',5), ('Wed, 02 Dec 2026 11:00:00 GMT',0)])
def test_retry_after_parsing(value, expected):
    assert retry_after_seconds(value, now=datetime(2026,12,2,12,tzinfo=timezone.utc)) == expected


async def controller():
    client = redis.from_url(os.getenv('REDIS_URL', 'redis://redis:6379/0'))
    return TrafficController(client, namespace='cooldown-test-' + uuid.uuid4().hex)


async def cleanup(c):
    await c.redis.delete(*(key for p in 'ABC' for key in (*c.keys(p), c.cooldown_key(p))))
    await c.redis.aclose()


def test_cooldown_shared_skipped_extended_and_expired(monkeypatch):
    monkeypatch.setattr(router, '_counter', itertools.count())
    async def run():
        c = await controller()
        other = TrafficController(c.redis, namespace=c.namespace)
        try:
            await c.record_cooldown('A', 10)
            before = (await other.cooldowns(['A']))['A']
            await other.record_cooldown('A', 1)
            after = (await c.cooldowns(['A']))['A']
            assert 9000 < after <= before
            choices = [(await router.select_available_provider(other)).name for _ in range(6)]
            assert choices == ['B','C','B','C','B','C']
            # Admission rechecks cooldown atomically if it begins after selection.
            with pytest.raises(ProvidersCoolingDown):
                async with other.admit('A'):
                    pytest.fail('Cooling provider was contacted')
            assert await c.redis.zcard(c.keys('A')[2]) == 0
            # Shorten only the test TTL to verify Redis expiry without a long wait.
            await c.redis.pexpire(c.cooldown_key('A'), 10)
            await asyncio.sleep(.03)
            assert (await c.cooldowns(['A']))['A'] == 0
            choices = [(await router.select_available_provider(other)).name for _ in range(3)]
            assert set(choices) == {'A','B','C'}
        finally:
            await cleanup(c)
    asyncio.run(run())


def test_all_cooling_returns_earliest_retry():
    async def run():
        c = await controller()
        try:
            for name, seconds in [('A',10), ('B',5), ('C',8)]:
                await c.record_cooldown(name, seconds)
            with pytest.raises(ProvidersCoolingDown) as exc:
                await router.select_available_provider(c)
            assert exc.value.retry_after == 5
        finally:
            await cleanup(c)
    asyncio.run(run())


@pytest.mark.django_db(transaction=True)
def test_view_records_429_and_skips_provider_without_retry(monkeypatch):
    monkeypatch.setenv('DJANGO_SETTINGS_MODULE','config.settings')
    from django.test import RequestFactory
    from gateway import views
    monkeypatch.setattr(router, '_counter', itertools.count())
    async def run():
        c = await controller()
        calls = []
        def handler(request):
            calls.append(str(request.url))
            if str(request.url) == router.PROVIDERS[0].url:
                return httpx.Response(429, json={'error':'limited'}, headers={'Retry-After':'10'})
            return httpx.Response(200, json={'ok':True})
        try:
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                monkeypatch.setattr(views,'get_http_client',lambda:client)
                monkeypatch.setattr(views,'get_traffic_control',lambda:c)
                def request():
                    return RequestFactory().post('/api/v1/process/',data='{}',content_type='application/json')
                first = await views.process_request(request())
                assert first.status_code == 429
                assert first['Retry-After'] == '10'
                assert len(calls) == 1  # Original POST is never retried.
                assert (await c.cooldowns(['A']))['A'] > 0
                second = await views.process_request(request())
                assert second.status_code == 200
                assert second['X-Provider'] in ('B','C')
                assert calls.count(router.PROVIDERS[0].url) == 1
                for name in 'BC': await c.record_cooldown(name, 10)
                rejected = await views.process_request(request())
                assert rejected.status_code == 503
                assert int(rejected['Retry-After']) > 0
                assert len(calls) == 2
        finally:
            await cleanup(c)
    asyncio.run(run())


@pytest.mark.django_db(transaction=True)
def test_cooldown_redis_failure_returns_503_without_upstream(monkeypatch):
    monkeypatch.setenv('DJANGO_SETTINGS_MODULE','config.settings')
    from django.test import RequestFactory
    from gateway import views
    from redis.exceptions import ConnectionError
    class BrokenRedis:
        async def eval(self,*args): raise ConnectionError('offline')
    monkeypatch.setattr(views,'get_traffic_control',lambda:TrafficController(BrokenRedis()))
    async def forbidden(*args,**kwargs): pytest.fail('Upstream contacted during Redis outage')
    monkeypatch.setattr(views,'call_provider',forbidden)
    async def run():
        response=await views.process_request(RequestFactory().post('/api/v1/process/',data='{}',content_type='application/json'))
        assert response.status_code == 503
    asyncio.run(run())
