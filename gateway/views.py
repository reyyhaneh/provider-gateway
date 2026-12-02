
import asyncio
import json

import httpx
from django.http import HttpResponse, JsonResponse
from django.views.decorators.csrf import csrf_exempt

from .services.traffic_control import (
    GatewayBusy, ProviderRateLimited, TrafficControlUnavailable, get_traffic_control,
)
from .services.http_client import get_http_client
from .services.provider_router import (
    call_provider,
    select_provider,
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

    provider = select_provider()

    try:
        async with get_traffic_control().admit(provider.name):
            async with asyncio.timeout(12.0):
                response = await call_provider(
                    provider,
                    payload,
                    client=get_http_client(),
                )

    except (GatewayBusy, ProviderRateLimited, TrafficControlUnavailable) as exc:
        if isinstance(exc, ProviderRateLimited):
            status, error = 429, "Provider rate limit exceeded"
        elif isinstance(exc, GatewayBusy):
            status, error = 503, "Gateway or provider busy"
        else:
            status, error = 503, "Traffic control unavailable"
        result = JsonResponse({"error": error, "provider": provider.name}, status=status)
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
        result["Retry-After"] = response.headers.get("Retry-After", "1")
    result["X-Provider"] = provider.name
    return result
