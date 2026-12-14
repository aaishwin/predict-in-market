"""The one `httpx.AsyncClient` per process (plan P6-D9) and a bounded body reader.

Two venue packages share one connection pool through this module: `pme.platform` is the
lowest layer, so both reach it and neither reaches the other. D-09 names two policies
this factory pins, so neither venue re-decides them (P6-D10): `follow_redirects=False`,
because a 302 into an unauthenticated host must be reported and not followed, and a
streamed response-size cap, because a venue bug or a hostile body must not be buffered
whole before anything notices.
"""

import httpx

# A body above this is refused rather than held in memory: 8 MiB is well over the largest
# documented Kalshi page and well under the process budget the bronze buffer leaves.
MAX_RESPONSE_BYTES: int = 8 * 1024 * 1024

# Finite, so a stalled venue surfaces as a timeout instead of a hung capture loop. One
# value for connect, write and read: the venue contract is a single small GET.
DEFAULT_TIMEOUT_S = 10.0

# One client per base URL, created on first use. Nothing is created at import, so an
# offline test never opens a socket just by importing this module.
_clients: dict[str | None, httpx.AsyncClient] = {}


class ResponseTooLarge(Exception):
    """A body exceeded `max_bytes`, raised while reading rather than after buffering."""


def shared_client(
    *,
    base_url: str | None = None,
    client: httpx.AsyncClient | None = None,
    max_bytes: int = MAX_RESPONSE_BYTES,
) -> httpx.AsyncClient:
    """The process-wide client for `base_url`, or `client` itself when one is injected.

    An injected client is returned unchanged and never cached: it is how a
    `MockTransport` fixture replay runs offline, and caching it would hand a test's
    transport to the next caller. `max_bytes` is validated here but enforced by
    `read_capped`, which carries the same default; the cap belongs to the read, not to
    the connection.

    A cached client is only returned while it is open: one closed by any caller with
    `aclose()` is replaced with a fresh one here, because the cache is the only place a
    client is created and handing out a closed one turns the next request into a
    `RuntimeError`. So closing a client obtained here is not how one caller releases
    "its" client — `close_shared_client` is a process-shutdown operation.
    """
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
        # Proxy environment variables are not part of the venue contract, and a stray
        # `HTTP_PROXY` in a deploy would silently route signed requests elsewhere.
        trust_env=False,
    )
    _clients[base_url] = created
    return created


async def read_capped(response: httpx.Response, *, max_bytes: int = MAX_RESPONSE_BYTES) -> bytes:
    """The whole body as bytes, or `ResponseTooLarge` as soon as the cap is passed.

    Reads in chunks through `aiter_bytes` so the check runs per chunk and the read stops
    where it is refused; a 1 GiB body costs the cap, not 1 GiB of RAM. Non-2xx is not
    this function's business: the caller decides what a status means.
    """
    if max_bytes < 1:
        raise ValueError("max_bytes must be positive")
    chunks: list[bytes] = []
    total = 0
    async for chunk in response.aiter_bytes():
        total += len(chunk)
        if total > max_bytes:
            # Mirrors `AsyncClient.send`: a refused body is never read, so the connection
            # goes back to the pool here instead of waiting for the caller to remember.
            await response.aclose()
            raise ResponseTooLarge(
                f"response body exceeds the {max_bytes} byte cap: {total} bytes read"
            )
        chunks.append(chunk)
    return b"".join(chunks)


async def close_shared_client() -> None:
    """Close and forget every cached client: a process-shutdown operation, not a release.

    Every venue client shares one pool, so this closes the pool for all of them; a caller
    that wants to stop using its client stops calling it. Idempotent, so a shutdown path
    may run it again and the next `shared_client` call creates a fresh pool.
    """
    cached = list(_clients.values())
    _clients.clear()
    for client in cached:
        await client.aclose()
