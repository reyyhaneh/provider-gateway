import httpx


_client: httpx.AsyncClient | None = None


def start_http_client() -> None:
    global _client

    if _client is not None:
        raise RuntimeError("HTTP client already started")

    _client = httpx.AsyncClient(
        timeout=httpx.Timeout(
            12.0,
            connect=3.0,
            pool=1.0,
        ),
        limits=httpx.Limits(
            max_connections=100,
            max_keepalive_connections=20,
            keepalive_expiry=10.0,
        ),
        trust_env=False,
    )


def get_http_client() -> httpx.AsyncClient:
    if _client is None:
        raise RuntimeError("HTTP client not initialized")

    return _client


async def close_http_client() -> None:
    global _client

    if _client is not None:
        await _client.aclose()
        _client = None
