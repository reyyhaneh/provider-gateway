import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager

import httpx
import pytest
import redis.asyncio as redis
from redis.exceptions import ConnectionError

from gateway.services import traffic_control as tc
from gateway.services.traffic_middleware import TrafficControlMiddleware


async def real_controller():
    client = redis.from_url(os.getenv('REDIS_URL', 'redis://redis:6379/0'))
    controller = tc.TrafficController(client, namespace='test-' + uuid.uuid4().hex)
    return controller


async def cleanup(c):
    keys = list({key for p in 'ABC' for key in (*c.keys(p), c.cooldown_key(p))})
    await c.redis.delete(*keys)
    await c.redis.aclose()


def test_shared_provider_concurrency_and_release():
    async def run():
        c = await real_controller()
        other = tc.TrafficController(c.redis, namespace=c.namespace)
        c.provider_limits['A'] = other.provider_limits['A'] = 1
        c.rate_limits['A'] = other.rate_limits['A'] = 100
        try:
            async with c.admit('A'):
                with pytest.raises(tc.GatewayBusy):
                    async with other.admit('A'):
                        pytest.fail('Exceeded shared concurrency')
                async with other.admit('B'):
                    pass  # A saturation must not prevent B from running.
            async with other.admit('A'):
                pass
        finally:
            await cleanup(c)
    asyncio.run(run())


def test_shared_gateway_capacity():
    async def run():
        c = await real_controller()
        c.gateway_limit = 1
        try:
            async with c.admit('A'):
                with pytest.raises(tc.GatewayBusy):
                    async with c.admit('B'):
                        pytest.fail('Exceeded gateway capacity')
        finally:
            await cleanup(c)
    asyncio.run(run())


def test_rolling_rate_limit_does_not_reset_at_second_boundary():
    async def run():
        c = await real_controller()
        c.rate_limits['A'] = 1
        try:
            # Insert a recent admission just before a Redis second boundary.
            # Advance to just after it: a fixed-window counter would allow it.
            sec, micro = await c.redis.time()
            if micro > 800000:
                await asyncio.sleep((1000000-micro)/1000000 + 0.01)
                sec, micro = await c.redis.time()
            boundary = (sec + 1) * 1000
            await c.redis.zadd(c.keys('A')[2], {'previous': boundary - 100})
            await asyncio.sleep((1000000-micro)/1000000 + 0.01)
            with pytest.raises(tc.ProviderRateLimited):
                async with c.admit('A'):
                    pytest.fail('Boundary burst allowed')
            await c.redis.zadd(c.keys('A')[2], {'previous': boundary - 2000})
            async with c.admit('A'):
                pass
        finally:
            await cleanup(c)
    asyncio.run(run())


def test_atomic_rate_limit_across_controllers():
    async def run():
        c = await real_controller()
        c.provider_limits['A'] = 50
        c.rate_limits['A'] = 2
        other = tc.TrafficController(c.redis, namespace=c.namespace)
        other.provider_limits['A'] = 50
        other.rate_limits['A'] = 2
        async def attempt(controller):
            try:
                async with controller.admit('A'):
                    return True
            except tc.ProviderRateLimited:
                return False
        try:
            results = await asyncio.gather(*(attempt(c if i%2 else other) for i in range(20)))
            assert sum(results) == 2
            assert await c.redis.zcard(c.keys('A')[0]) == 0
            assert await c.redis.zcard(c.keys('A')[1]) == 0
        finally:
            await cleanup(c)
    asyncio.run(run())


@pytest.mark.parametrize('cancel', [False, True])
def test_slots_released_after_exception_or_cancellation(cancel):
    async def run():
        c = await real_controller()
        entered = asyncio.Event()
        async def request():
            async with c.admit('A'):
                entered.set()
                if cancel:
                    await asyncio.Event().wait()
                raise ValueError('upstream failed')
        try:
            task = asyncio.create_task(request())
            await entered.wait()
            if cancel:
                task.cancel()
            with pytest.raises(asyncio.CancelledError if cancel else ValueError):
                await task
            assert await c.redis.zcard(c.keys('A')[0]) == 0
            assert await c.redis.zcard(c.keys('A')[1]) == 0
        finally:
            await cleanup(c)
    asyncio.run(run())


def test_expired_worker_lease_is_reclaimed():
    async def run():
        c = await real_controller()
        c.gateway_limit = 1
        try:
            await c.redis.zadd(c.keys('A')[0], {'crashed-worker': 1})
            await c.redis.zadd(c.keys('A')[1], {'crashed-worker': 1})
            async with c.admit('A'):
                pass
        finally:
            await cleanup(c)
    asyncio.run(run())


def test_redis_outage_fails_closed():
    class BrokenRedis:
        async def eval(self, *args):
            raise ConnectionError('offline')
    async def run():
        c = tc.TrafficController(BrokenRedis())
        with pytest.raises(tc.TrafficControlUnavailable):
            async with c.admit('A'):
                pytest.fail('Provider called without protection')
    asyncio.run(run())


def test_local_overload_rejected_before_reading_body(monkeypatch):
    async def run():
        c = tc.TrafficController(None)
        c.gateway_limit = 1
        monkeypatch.setattr(tc, '_controller', c)
        async def forbidden(*args):
            pytest.fail('Must reject before reading body or calling Django')
        events = []
        async def send(event): events.append(event)
        with c.gateway_slot():
            await TrafficControlMiddleware(forbidden)(
                {'type':'http', 'path':'/api/v1/process/'}, forbidden, send)
        assert events[0]['status'] == 503
        assert c.local_active == 0
    asyncio.run(run())


def test_oversized_chunked_body_is_rejected(monkeypatch):
    async def run():
        c = tc.TrafficController(None)
        monkeypatch.setattr(tc, '_controller', c)
        chunks = iter([{'type':'http.request','body':b'x'*40000,'more_body':True},
                       {'type':'http.request','body':b'x'*40000,'more_body':False}])
        async def receive(): return next(chunks)
        async def downstream(*args): pytest.fail('Oversized body reached Django')
        events = []
        async def send(e): events.append(e)
        await TrafficControlMiddleware(downstream)({'type':'http','path':'/api/v1/process/'}, receive, send)
        assert events[0]['status'] == 413
        assert c.local_active == 0
    asyncio.run(run())


@pytest.mark.parametrize('exception,status', [(tc.GatewayBusy,503), (tc.ProviderRateLimited,429),
                                             (tc.TrafficControlUnavailable,503)])
@pytest.mark.django_db(transaction=True)
def test_view_maps_rejections_without_upstream_calls(monkeypatch, exception, status):
    monkeypatch.setenv("DJANGO_SETTINGS_MODULE", "config.settings")
    from django.test import RequestFactory
    from gateway import views
    from gateway.services.provider_router import PROVIDERS
    async def select_available(controller):
        return PROVIDERS[0]
    monkeypatch.setattr(views, 'select_available_provider', select_available)
    class Controller:
        async def record_cooldown(self, provider, seconds):
            pass
        @asynccontextmanager
        async def admit(self, name):
            raise exception()
            yield
    monkeypatch.setattr(views, 'get_traffic_control', lambda: Controller())
    async def forbidden(*args, **kwargs): pytest.fail('Rejected request reached upstream')
    monkeypatch.setattr(views, 'call_provider', forbidden)
    async def run():
        response = await views.process_request(RequestFactory().post('/api/v1/process/', data='{}', content_type='application/json'))
        assert response.status_code == status
        assert response['Retry-After'] == '1'
    asyncio.run(run())


def test_lifecycle_starts_and_closes_both_resources():
    from gateway.services.connection_pool import ProviderPoolMiddleware
    from gateway.services.http_client import get_http_client
    async def run():
        incoming = asyncio.Queue()
        events = asyncio.Queue()
        async def downstream(*args): pytest.fail('Lifespan reached Django')
        app = TrafficControlMiddleware(ProviderPoolMiddleware(downstream))
        task = asyncio.create_task(app({'type':'lifespan'}, incoming.get, events.put))
        await incoming.put({'type':'lifespan.startup'})
        assert (await events.get())['type'] == 'lifespan.startup.complete'
        client = get_http_client()
        assert tc.get_traffic_control() is not None
        await incoming.put({'type':'lifespan.shutdown'})
        assert (await events.get())['type'] == 'lifespan.shutdown.complete'
        await task
        assert client.is_closed
        with pytest.raises(RuntimeError): tc.get_traffic_control()
    asyncio.run(run())


@pytest.mark.parametrize('outcome,status', [('ok',200), ('rate',429), ('timeout',504),
                                          ('connection',502), ('pool',503)])
@pytest.mark.django_db(transaction=True)
def test_view_upstream_results_release_admission(monkeypatch, outcome, status):
    monkeypatch.setenv('DJANGO_SETTINGS_MODULE', 'config.settings')
    from django.test import RequestFactory
    from gateway import views
    from gateway.services.provider_router import PROVIDERS
    async def select_available(controller):
        return PROVIDERS[0]
    monkeypatch.setattr(views, 'select_available_provider', select_available)
    released = []
    class Controller:
        async def record_cooldown(self, provider, seconds):
            pass
        @asynccontextmanager
        async def admit(self, name):
            try:
                yield
            finally:
                released.append(True)
    async def run():
        def handler(request):
            if outcome == 'timeout': raise httpx.ReadTimeout('slow', request=request)
            if outcome == 'connection': raise httpx.ConnectError('offline', request=request)
            if outcome == 'pool': raise httpx.PoolTimeout('busy', request=request)
            return httpx.Response(429 if outcome == 'rate' else 200, json={'ok':True}, headers={'Retry-After':'2'})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            monkeypatch.setattr(views, 'get_traffic_control', lambda: Controller())
            monkeypatch.setattr(views, 'get_http_client', lambda: client)
            response = await views.process_request(RequestFactory().post('/api/v1/process/', data='{}', content_type='application/json'))
            assert response.status_code == status
            assert released == [True]
            if outcome == 'rate': assert response['Retry-After'] == '2'
    asyncio.run(run())


def test_redis_startup_failure_stops_application(monkeypatch):
    from gateway.services import traffic_middleware as middleware
    async def fail_start(): raise ConnectionError('offline')
    monkeypatch.setattr(middleware, 'start_traffic_control', fail_start)
    async def run():
        events = []
        async def receive(): return {'type':'lifespan.startup'}
        async def send(event): events.append(event)
        async def downstream(*args): pytest.fail('Started without Redis protection')
        await middleware.TrafficControlMiddleware(downstream)({'type':'lifespan'}, receive, send)
        assert events[0]['type'] == 'lifespan.startup.failed'
    asyncio.run(run())
