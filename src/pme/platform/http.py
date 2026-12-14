import httpx

MAX_RESPONSE_BYTES: int = 8 * 1024 * 1024

DEFAULT_TIMEOUT_S = 10.0

_clients: dict[str | None, httpx.AsyncClient] = {}


class ResponseTooLarge(Exception):
    pass


def shared_client(
    *,
    base_url: str | None = None,
    client: httpx.AsyncClient | None = None,
    max_bytes: int = MAX_RESPONSE_BYTES,
) -> httpx.AsyncClient:
    if max_bytes < 1:
        raise ValueError("max_bytes must be positive")
    if client is not None:
        return client
    cached = _clients.get(base_url)
    if cached is not None and not cached.is_closed:
        return cached
    created = httpx.AsyncClient(
        base_url="" if base_url is None else base_url,
        follow_redirects=False,
        timeout=DEFAULT_TIMEOUT_S,
        trust_env=False,
    )
    _clients[base_url] = created
    return created


async def read_capped(response: httpx.Response, *, max_bytes: int = MAX_RESPONSE_BYTES) -> bytes:
    if max_bytes < 1:
        raise ValueError("max_bytes must be positive")
    chunks: list[bytes] = []
    total = 0
    async for chunk in response.aiter_bytes():
        total += len(chunk)
        if total > max_bytes:
            await response.aclose()
            raise ResponseTooLarge(
                f"response body exceeds the {max_bytes} byte cap: {total} bytes read"
            )
        chunks.append(chunk)
    return b"".join(chunks)


async def close_shared_client() -> None:
    cached = list(_clients.values())
    _clients.clear()
    for client in cached:
        await client.aclose()
