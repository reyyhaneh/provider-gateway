import asyncio
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import httpx
import pytest
from django.db import DatabaseError
from django.test import RequestFactory

from gateway import views
from gateway.models import RequestRecord
from gateway.services.provider_router import Provider
from gateway.services.traffic_control import GatewayBusy

pytestmark = pytest.mark.django_db(transaction=True)


@pytest.mark.parametrize('outcome,status,upstream,error', [
    ('ok',200,200,''), ('upstream_error',500,500,'Upstream HTTP 500'),
    ('limited',429,429,'Upstream HTTP 429'), ('timeout',504,None,'Upstream timeout'),
    ('offline',502,None,'Upstream unavailable'), ('busy',503,None,'Gateway or provider busy'),
])
def test_request_result_persisted(monkeypatch, outcome, status, upstream, error):
    class Controller:
        @asynccontextmanager
        async def admit(self, provider):
            if outcome == 'busy': raise GatewayBusy()
            yield
        async def record_cooldown(self, *args): pass
    async def select(controller): return Provider('A','http://mock.test/v1/process')
    monkeypatch.setattr(views,'get_traffic_control',lambda:Controller())
    monkeypatch.setattr(views,'select_available_provider',select)

    async def run():
        def handler(request):
            if outcome == 'timeout': raise httpx.ReadTimeout('slow',request=request)
            if outcome == 'offline': raise httpx.ConnectError('offline',request=request)
            code = 500 if outcome == 'upstream_error' else 429 if outcome == 'limited' else 200
            return httpx.Response(code,json={'reply':'hello'},headers={'Retry-After':'2'})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            monkeypatch.setattr(views,'get_http_client',lambda:client)
            request = RequestFactory().post('/api/v1/process/',data='{"message":"hello"}',content_type='application/json')
            response = await views.process_request(request)
        assert response.status_code == status
        row = await RequestRecord.objects.aget(request_id=response['X-Request-ID'])
        assert row.provider == ('' if outcome == 'busy' else 'A')
        assert row.status_code == status
        assert row.upstream_status_code == upstream
        assert row.error == error
        assert row.duration_ms >= 0
        assert row.request_bytes == len(request.body)
        assert row.response_bytes == len(response.content)
        assert row.created_at is not None
        assert await RequestRecord.objects.acount() == 1
    asyncio.run(run())


@pytest.mark.parametrize('exception,status,error', [
    (asyncio.CancelledError,499,'Request cancelled'), (ValueError,500,'Internal gateway error')])
def test_exception_and_cancellation_audited(monkeypatch, exception, status, error):
    async def broken(payload,record): raise exception()
    monkeypatch.setattr(views,'_process_payload',broken)
    async def run():
        with pytest.raises(exception):
            await views.process_request(RequestFactory().post('/api/v1/process/',data='{}',content_type='application/json'))
        row=await RequestRecord.objects.aget()
        assert row.status_code == status
        assert row.error == error
    asyncio.run(run())


def test_database_failure_does_not_replace_completed_result(monkeypatch, caplog):
    import logging
    logger = logging.getLogger('gateway')
    monkeypatch.setattr(logger, 'handlers', [*logger.handlers, caplog.handler])
    from django.http import JsonResponse
    async def processed(payload,record): return JsonResponse({'ok':True})
    monkeypatch.setattr(views,'_process_payload',processed)
    monkeypatch.setattr(RequestRecord,'asave',AsyncMock(side_effect=DatabaseError('unavailable')))
    async def run():
        response=await views.process_request(RequestFactory().post('/api/v1/process/',data='{}',content_type='application/json'))
        assert response.status_code == 200
        assert 'X-Request-ID' in response
        assert await RequestRecord.objects.acount() == 0
    asyncio.run(run())
    assert 'request_record_save_failed' in caplog.text


@pytest.mark.parametrize('body', ['{', '[]'])
def test_invalid_requests_not_persisted(body):
    async def run():
        response=await views.process_request(RequestFactory().post('/api/v1/process/',data=body,content_type='application/json'))
        assert response.status_code == 400
        assert await RequestRecord.objects.acount() == 0
    asyncio.run(run())
