from dataclasses import dataclass

import httpx

MAX_RESPONSE_BYTES: int = 8 * 1024 * 1024
DEFAULT_TIMEOUT_S = 10.0
_clients: dict[str | None, httpx.AsyncClient] = {}


class ResponseTooLarge(Exception):
    pass


@dataclass(frozen=True)
class Retry:
    status: int
    reason: str


@dataclass(frozen=True)
class Fail:
    status: int
    reason: str
    ok: bool


def shared_client(
    *, base_url: str | None = None, client: httpx.AsyncClient | None = None
) -> httpx.AsyncClient:
    if client is not None:
        return client
    cached = _clients.get(base_url)
    if cached is None or cached.is_closed:
        cached = _clients[base_url] = httpx.AsyncClient(
            base_url="" if base_url is None else base_url,
            follow_redirects=False,
            timeout=DEFAULT_TIMEOUT_S,
            trust_env=False,
        )
    return cached


async def read_capped(response: httpx.Response, *, max_bytes: int = MAX_RESPONSE_BYTES) -> bytes:
    if max_bytes < 1:
        raise ValueError("max_bytes must be positive")
    body = bytearray()
    async for chunk in response.aiter_bytes():
        body.extend(chunk)
        if len(body) > max_bytes:
            await response.aclose()
            raise ResponseTooLarge(
                f"response body exceeds the {max_bytes} byte cap: {len(body)} bytes read"
            )
    return bytes(body)


async def send_capped(
    client: httpx.AsyncClient, request: httpx.Request, max_bytes: int
) -> tuple[int, bytes, dict[str, str]]:
    response = await client.send(request, stream=True)
    try:
        raw = await read_capped(response, max_bytes=max_bytes)
        return response.status_code, raw, dict(response.headers)
    finally:
        await response.aclose()


async def close_shared_client() -> None:
    cached = list(_clients.values())
    _clients.clear()
    for client in cached:
        await client.aclose()
