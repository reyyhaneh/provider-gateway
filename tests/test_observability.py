import asyncio
import json
import logging
import uuid
from contextlib import asynccontextmanager

import httpx
import pytest
from django.test import RequestFactory

from gateway.services import observability as obs
from gateway.services import observability_middleware as middleware
from gateway.services.provider_router import Provider, call_provider


@pytest.mark.parametrize('status', [200,400,429,503])
def test_middleware_logs_counts_and_correlates(monkeypatch, status):
    captured = []
    class Capture(logging.Handler):
        def emit(self, record): captured.append(json.loads(obs.JsonFormatter().format(record)))
    handler = Capture()
    monkeypatch.setattr(middleware.logger, 'handlers', [handler])
    telemetry = obs.Metrics()
    monkeypatch.setattr(middleware, 'metrics', telemetry)
    async def run():
        async def app(scope, receive, send):
            obs.update_context(provider='A',upstream_status_code=status)
            await send({'type':'http.response.start','status':status,'headers':[]})
            await send({'type':'http.response.body','body':b'{}'})
        events=[]
        async def send(e): events.append(e)
        async def receive(): return {'type':'http.request','body':b'{}'}
        await middleware.ObservabilityMiddleware(app)(
            {'type':'http','path':'/api/v1/process/','method':'POST','headers':[(b'authorization',b'secret')]},receive,send)
        request_id=dict(events[0]['headers'])[b'x-request-id'].decode()
        assert uuid.UUID(request_id)
        assert captured[0]['request_id']==request_id
        assert captured[0]['status_code']==status
        assert captured[0]['provider']=='A'
        assert captured[0]['duration_ms']>=0
        assert 'secret' not in json.dumps(captured)
        assert obs._context.get() is None
        snapshot=telemetry.snapshot()
        assert snapshot['requests_total']==1
        assert snapshot['errors_total']==int(status>=400)
        assert snapshot['in_flight']==0
        assert snapshot['by_provider']['A']['status_counts'][str(status)]==1
        assert snapshot['by_provider']['A']['latency_buckets_ms']['+Inf']==1
    asyncio.run(run())


def test_concurrent_requests_have_separate_ids(monkeypatch):
    telemetry=obs.Metrics()
    monkeypatch.setattr(middleware,'metrics',telemetry)
    async def run():
        async def app(scope,receive,send):
            await asyncio.sleep(.01)
            assert obs._context.get()['request_id']==scope['gateway_request_id']
            await send({'type':'http.response.start','status':200,'headers':[]})
        async def request():
            events=[]
            async def receive(): return {'type':'http.request','body':b'{}'}
            async def send(e): events.append(e)
            await middleware.ObservabilityMiddleware(app)({'type':'http','path':'/api/v1/process/','method':'POST'},receive,send)
            return dict(events[0]['headers'])[b'x-request-id']
        ids=await asyncio.gather(*(request() for _ in range(10)))
        assert len(set(ids))==10
        assert telemetry.snapshot()['requests_total']==10
        assert telemetry.snapshot()['in_flight']==0
    asyncio.run(run())


def test_cancellation_counted_and_context_cleared(monkeypatch):
    telemetry=obs.Metrics()
    monkeypatch.setattr(middleware,'metrics',telemetry)
    async def run():
        async def app(*args): raise asyncio.CancelledError()
        async def no_op(*args): pass
        with pytest.raises(asyncio.CancelledError):
            await middleware.ObservabilityMiddleware(app)({'type':'http','path':'/api/v1/process/','method':'POST'},no_op,no_op)
        assert telemetry.snapshot()['by_provider']['none']['status_counts']['499']==1
        assert telemetry.snapshot()['in_flight']==0
        assert obs._context.get() is None
    asyncio.run(run())


def test_metrics_snapshot_and_endpoint(monkeypatch):
    from gateway import views
    telemetry=obs.Metrics()
    monkeypatch.setattr(views,'metrics',telemetry)
    telemetry.started()
    telemetry.finished('B',503,600)
    async def run():
        response=await views.metrics_view(RequestFactory().get('/metrics'))
        data=json.loads(response.content)
        assert data['requests_total']==data['errors_total']==1
        row=data['by_provider']['B']
        assert row['duration_ms_avg']==600
        assert row['latency_buckets_ms']['500']==0
        assert row['latency_buckets_ms']['1000']==1
        assert response['Cache-Control']=='no-store'
        response=await views.metrics_view(RequestFactory().post('/metrics'))
        assert response.status_code==405
    asyncio.run(run())


@pytest.mark.django_db(transaction=True)
def test_id_forwarded_and_upstream_id_persisted(monkeypatch):
    from gateway import views
    from gateway.models import RequestRecord
    class Controller:
        @asynccontextmanager
        async def admit(self, provider): yield
    async def select(controller): return Provider('A','http://mock.test/v1/process')
    monkeypatch.setattr(views,'get_traffic_control',lambda:Controller())
    monkeypatch.setattr(views,'select_available_provider',select)
    request_id=str(uuid.uuid4())
    async def run():
        def handler(request):
            assert request.headers['X-Request-ID']==request_id
            return httpx.Response(200,json={'request_id':'provider-id-123'})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            monkeypatch.setattr(views,'get_http_client',lambda:client)
            request=RequestFactory().post('/api/v1/process/',data='{}',content_type='application/json')
            request.scope={'gateway_request_id':request_id}
            response=await views.process_request(request)
        row=await RequestRecord.objects.aget(request_id=request_id)
        assert row.upstream_request_id=='provider-id-123'
        assert response['X-Request-ID']==request_id
    asyncio.run(run())


def test_early_admission_rejection_has_id_and_metrics(monkeypatch):
    from gateway.services import traffic_control as tc
    from gateway.services.traffic_middleware import TrafficControlMiddleware
    telemetry=obs.Metrics()
    monkeypatch.setattr(middleware,'metrics',telemetry)
    controller=tc.TrafficController(None)
    controller.gateway_limit=1
    monkeypatch.setattr(tc,'_controller',controller)
    async def run():
        async def forbidden(*args): pytest.fail('Early rejection reached body/application')
        events=[]
        async def send(e): events.append(e)
        app=middleware.ObservabilityMiddleware(TrafficControlMiddleware(forbidden))
        with controller.gateway_slot():
            await app({'type':'http','path':'/api/v1/process/','method':'POST'},forbidden,send)
        assert events[0]['status']==503
        assert b'x-request-id' in dict(events[0]['headers'])
        assert telemetry.snapshot()['by_provider']['none']['status_counts']['503']==1
    asyncio.run(run())


def test_disconnect_before_body_counted_as_499(monkeypatch):
    telemetry=obs.Metrics()
    monkeypatch.setattr(middleware,'metrics',telemetry)
    async def run():
        async def app(scope,receive,send): await receive()
        async def receive(): return {'type':'http.disconnect'}
        async def send(e): pytest.fail('Disconnected request sent a response')
        await middleware.ObservabilityMiddleware(app)({'type':'http','path':'/api/v1/process/','method':'POST'},receive,send)
        assert telemetry.snapshot()['by_provider']['none']['status_counts']['499']==1
        assert telemetry.snapshot()['in_flight']==0
    asyncio.run(run())
