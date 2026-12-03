import asyncio
import itertools
import os
import uuid
from contextlib import asynccontextmanager

import httpx
import pytest
import redis.asyncio as redis

from gateway.services import provider_router as router
from gateway.services.provider_cooldown import ProvidersCoolingDown
from gateway.services.traffic_control import (
    TrafficController, GatewayAtCapacity, GatewayBusy, ProviderRateLimited,
    TrafficControlUnavailable,
)


async def controller():
    return TrafficController(redis.from_url(os.getenv('REDIS_URL','redis://redis:6379/0')),
                             namespace='capacity-test-'+uuid.uuid4().hex)


async def cleanup(c):
    await c.redis.delete(*(key for p in 'ABC' for key in (*c.keys(p), c.cooldown_key(p))))
    await c.redis.aclose()


@pytest.mark.parametrize('blocked', ['capacity','rate','cooldown'])
def test_falls_back_and_reserves_only_actual_provider(blocked):
    async def run():
        c=await controller()
        other=TrafficController(c.redis, namespace=c.namespace)
        try:
            if blocked=='capacity':
                c.provider_limits['A']=other.provider_limits['A']=1
                # Represent another worker's active call with a live lease.
                sec,micro=await c.redis.time()
                expiry=sec*1000+micro//1000+20000
                await c.redis.zadd(c.keys('A')[1],{'other-worker':expiry})
            elif blocked=='rate':
                c.rate_limits['A']=other.rate_limits['A']=1
                async with c.admit('A'): pass
            else:
                await c.record_cooldown('A',10)
            before=await c.redis.zcard(c.keys('A')[2])
            async with router.admit_available_provider(other,router.PROVIDERS[0]) as provider:
                assert provider.name=='B'
                assert await c.redis.zcard(c.keys('B')[0])==1
                assert await c.redis.zcard(c.keys('B')[1])==1
                assert await c.redis.zcard(c.keys('A')[2])==before
            assert await c.redis.zcard(c.keys('B')[0])==0
            assert await c.redis.zcard(c.keys('B')[1])==0
        finally:
            await cleanup(c)
    asyncio.run(run())


def test_parallel_requests_cannot_overbook_shared_capacity():
    async def run():
        c=await controller()
        other=TrafficController(c.redis,namespace=c.namespace)
        for p in 'ABC':
            c.provider_limits[p]=other.provider_limits[p]=1
            c.rate_limits[p]=other.rate_limits[p]=100
        release=asyncio.Event()
        admitted=[]
        decisions=0
        all_decided=asyncio.Event()
        async def request(control):
            nonlocal decisions
            try:
                async with router.admit_available_provider(control,router.PROVIDERS[0]) as p:
                    admitted.append(p.name)
                    decisions+=1
                    if decisions==10: all_decided.set()
                    await release.wait()
            except GatewayBusy:
                decisions+=1
                if decisions==10: all_decided.set()
        tasks=[asyncio.create_task(request(c if i%2 else other)) for i in range(10)]
        try:
            await asyncio.wait_for(all_decided.wait(),3)
            assert sorted(admitted)==['A','B','C']
            assert await c.redis.zcard(c.keys('A')[0])==3
        finally:
            release.set()
            await asyncio.gather(*tasks)
            assert await c.redis.zcard(c.keys('A')[0])==0
            await cleanup(c)
    asyncio.run(run())


@pytest.mark.parametrize('failure',[GatewayAtCapacity,TrafficControlUnavailable])
def test_global_saturation_or_redis_failure_stops_selection(failure):
    class Controller:
        calls=[]
        @asynccontextmanager
        async def admit(self,name):
            self.calls.append(name)
            raise failure()
            yield
    async def run():
        c=Controller()
        with pytest.raises(failure):
            async with router.admit_available_provider(c,router.PROVIDERS[0]):
                pytest.fail('Unexpected admission')
        assert c.calls==['A']
    asyncio.run(run())


@pytest.mark.parametrize('failure', [GatewayBusy,ProviderRateLimited,ProvidersCoolingDown])
def test_all_providers_unavailable_have_controlled_error(failure):
    class Controller:
        @asynccontextmanager
        async def admit(self,name):
            raise failure(2)
            yield
    async def run():
        with pytest.raises(failure):
            async with router.admit_available_provider(Controller(),router.PROVIDERS[0]):
                pytest.fail('Unexpected admission')
    asyncio.run(run())


@pytest.mark.parametrize('failure',[httpx.ConnectError,httpx.ReadTimeout,asyncio.CancelledError])
def test_call_failure_never_tries_another_provider(failure):
    calls=[]
    released=[]
    class Controller:
        @asynccontextmanager
        async def admit(self,name):
            calls.append(name)
            try: yield
            finally: released.append(name)
    async def run():
        with pytest.raises(failure):
            async with router.admit_available_provider(Controller(),router.PROVIDERS[0]):
                raise failure('failed')
        assert calls==released==['A']
    asyncio.run(run())


@pytest.mark.django_db(transaction=True)
def test_view_routes_once_and_records_actual_provider(monkeypatch):
    from django.test import RequestFactory
    from gateway import views
    from gateway.models import RequestRecord
    monkeypatch.setattr(router,'_counter',itertools.count())
    async def run():
        c=await controller()
        c.provider_limits['A']=1
        sec,micro=await c.redis.time()
        await c.redis.zadd(c.keys('A')[1],{'full':sec*1000+micro//1000+20000})
        monkeypatch.setattr(views,'get_traffic_control',lambda:c)
        seen=[]
        def handler(request):
            seen.append(str(request.url))
            return httpx.Response(200,json={'ok':True})
        try:
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                monkeypatch.setattr(views,'get_http_client',lambda:client)
                result=await views.process_request(RequestFactory().post('/api/v1/process/',data='{}',content_type='application/json'))
            assert result.status_code==200
            assert result['X-Provider']=='B'
            assert seen==[router.PROVIDERS[1].url]
            row=await RequestRecord.objects.aget(request_id=result['X-Request-ID'])
            assert row.provider=='B'
        finally:
            await cleanup(c)
    asyncio.run(run())


@pytest.mark.parametrize('upstream_status', [429,503])
def test_upstream_rejection_is_not_retried(upstream_status):
    seen=[]
    class Controller:
        @asynccontextmanager
        async def admit(self,name): yield
    async def run():
        def handler(request):
            seen.append(str(request.url))
            return httpx.Response(upstream_status)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            async with router.admit_available_provider(Controller(),router.PROVIDERS[0]) as p:
                response=await router.call_provider(p,{},client=client)
                assert response.status_code==upstream_status
        assert seen==[router.PROVIDERS[0].url]
    asyncio.run(run())
