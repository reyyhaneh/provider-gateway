
import asyncio
import json
import time
import uuid

import httpx
from django.http import HttpResponse, JsonResponse
from django.views.decorators.csrf import csrf_exempt

from .models import RequestRecord
from .services.observability import metrics, update_context
from .services.persistence import save_request_record

from .services.traffic_control import (
    GatewayBusy, ProviderRateLimited, TrafficControlUnavailable, get_traffic_control,
)
from .services.provider_cooldown import ProvidersCoolingDown, retry_after_seconds
from .services.http_client import get_http_client
from .services.provider_router import (
    admit_available_provider,
    call_provider,
    select_available_provider,
)


@csrf_exempt
async def process_request(request):
    if request.method != "POST":
        return JsonResponse(
            {"error": "Method not allowed"},
            status=405,
        )

    if len(request.body) > 64 * 1024:
        return JsonResponse(
            {"error": "Payload too large"},
            status=413,
        )

    try:
        payload = json.loads(request.body)
    except (ValueError, UnicodeDecodeError):
        return JsonResponse(
            {"error": "Invalid JSON"},
            status=400,
        )

    if not isinstance(payload, dict):
        return JsonResponse(
            {"error": "Expected a JSON object"},
            status=400,
        )

    started_at = time.perf_counter()
    request_id = getattr(request, "scope", {}).get("gateway_request_id") or uuid.uuid4()
    record = RequestRecord(request_id=request_id, request_bytes=len(request.body), status_code=500, duration_ms=0)
    try:
        result = await _process_payload(payload, record)
    except asyncio.CancelledError:
        record.status_code = 499  # Internal audit value: client disconnected.
        await save_request_record(record, started_at=started_at, error="Request cancelled")
        raise
    except Exception:
        await save_request_record(record, started_at=started_at, error="Internal gateway error")
        raise

    error = ""
    if result.status_code >= 400:
        if record.upstream_status_code == result.status_code:
            error = f"Upstream HTTP {record.upstream_status_code}"
        else:
            error = json.loads(result.content).get("error", "Gateway error")
    update_context(error=error)
    await save_request_record(record, started_at=started_at, response=result, error=error)
    result["X-Request-ID"] = str(record.request_id)
    return result


async def _process_payload(payload, record):
    provider = None
    try:
        controller = get_traffic_control()
        preferred = await select_available_provider(controller)
        async with admit_available_provider(controller, preferred) as provider:
            record.provider = provider.name
            update_context(provider=provider.name)
            async with asyncio.timeout(12.0):
                response = await call_provider(
                    provider,
                    payload,
                    client=get_http_client(),
                    request_id=str(record.request_id),
                )

            record.upstream_status_code = response.status_code
            upstream_id = response.headers.get("X-Request-ID", "")
            if not upstream_id and len(response.content) <= 64 * 1024:
                try:
                    body = response.json()
                    if isinstance(body, dict):
                        upstream_id = body.get("request_id", "")
                except ValueError:
                    pass
            record.upstream_request_id = upstream_id[:128] if isinstance(upstream_id, str) else ""
            update_context(upstream_status_code=response.status_code,
                           upstream_request_id=record.upstream_request_id)
            if response.status_code == 429:
                retry_seconds = retry_after_seconds(response.headers.get("Retry-After"))
                await controller.record_cooldown(provider.name, retry_seconds)

    except ProvidersCoolingDown as exc:
        result = JsonResponse({"error": "Providers cooling down"}, status=503)
        result["Retry-After"] = str(exc.retry_after)
        return result

    except (GatewayBusy, ProviderRateLimited, TrafficControlUnavailable) as exc:
        if isinstance(exc, ProviderRateLimited):
            status, error = 429, "Provider rate limit exceeded"
        elif isinstance(exc, GatewayBusy):
            status, error = 503, "Gateway or provider busy"
        else:
            status, error = 503, "Traffic control unavailable"
        result = JsonResponse({"error": error, "provider": provider.name if provider else None}, status=status)
        result["Retry-After"] = "1"
        return result

    except httpx.PoolTimeout:
        result = JsonResponse({"error": "Connection pool busy"}, status=503)
        result["Retry-After"] = "1"
        return result

    except (httpx.TimeoutException, TimeoutError):
        return JsonResponse(
            {
                "error": "Upstream timeout",
                "provider": provider.name,
            },
            status=504,
        )

    except httpx.RequestError:
        return JsonResponse(
            {
                "error": "Upstream unavailable",
                "provider": provider.name,
            },
            status=502,
        )

    result = HttpResponse(
        response.content,
        status=response.status_code,
        content_type=response.headers.get(
            "content-type",
            "application/octet-stream",
        ),
    )

    if response.status_code == 429:
        result["Retry-After"] = str(retry_seconds)
    result["X-Provider"] = provider.name
    return result


async def metrics_view(request):
    if request.method != "GET":
        response = JsonResponse({"error": "Method not allowed"}, status=405)
        response["Allow"] = "GET"
        return response
    response = JsonResponse(metrics.snapshot())
    response["Cache-Control"] = "no-store"
    return response
