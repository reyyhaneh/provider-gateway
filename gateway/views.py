
import json

import httpx
from django.http import HttpResponse, JsonResponse
from django.views.decorators.csrf import csrf_exempt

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
        response = await call_provider(
            provider,
            payload,
        )

    except httpx.TimeoutException:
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

    result["X-Provider"] = provider.name
    return result
