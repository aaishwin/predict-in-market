"""The one `AsyncClient` per process and the bounded body reader (plan task 1).

D-09 pins two behaviours, so both are asserted against behaviour rather than the source:
a 302 is counted once and returned instead of followed, and a body over the cap raises
with the read still in progress. pytest-asyncio is not a dependency, so each async body
runs through `asyncio.run` and closes what it created.
"""

import asyncio
from collections.abc import AsyncIterator

import httpx
import pytest

from pme.platform.http import (
    MAX_RESPONSE_BYTES,
    ResponseTooLarge,
    close_shared_client,
    read_capped,
    shared_client,
)

BASE_URL = "https://api.example.test"
# Nothing listens on the discard port, so a client that is really open fails to connect
# in microseconds instead of resolving a name, and a closed one raises `RuntimeError`.
UNREACHABLE_URL = "http://127.0.0.1:9"


def replay(transport: httpx.MockTransport) -> httpx.AsyncClient:
    # The injected client is what makes fixture replay offline: no socket, no network.
    return httpx.AsyncClient(transport=transport)


def test_a_302_is_returned_rather_than_followed() -> None:
    urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        urls.append(str(request.url))
        return httpx.Response(302, headers={"Location": "https://elsewhere.example.test/"})

    async def run() -> httpx.Response:
        client = shared_client(client=replay(httpx.MockTransport(handler)))
        try:
            return await client.get(f"{BASE_URL}/markets")
        finally:
            await client.aclose()

    response = asyncio.run(run())

    assert response.status_code == 302
    assert len(urls) == 1
    assert "elsewhere" not in urls[0]


def test_read_capped_stops_reading_at_the_cap() -> None:
    chunk_bytes = 10
    total_chunks = 10
    cap = chunk_bytes * 2 + 5
    pulled = 0

    async def body() -> AsyncIterator[bytes]:
        nonlocal pulled
        for _ in range(total_chunks):
            pulled += 1
            yield b"0" * chunk_bytes

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=body())

    async def run() -> str:
        client = shared_client(client=replay(httpx.MockTransport(handler)))
        try:
            async with client.stream("GET", f"{BASE_URL}/markets") as response:
                with pytest.raises(ResponseTooLarge) as raised:
                    await read_capped(response, max_bytes=cap)
        finally:
            await client.aclose()
        return str(raised.value)

    message = asyncio.run(run())

    assert f"{cap} byte cap" in message
    assert message.endswith(f"{pulled * chunk_bytes} bytes read")
    assert pulled < total_chunks
    assert pulled * chunk_bytes < chunk_bytes * total_chunks


def test_read_capped_returns_the_exact_bytes_under_the_cap() -> None:
    payload = b'\x00\xff{"market":"KXBTC","yes_bid":"0.04"}'

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=payload)

    async def run() -> bytes:
        client = shared_client(client=replay(httpx.MockTransport(handler)))
        try:
            async with client.stream("GET", f"{BASE_URL}/markets") as response:
                return await read_capped(response)
        finally:
            await client.aclose()

    assert asyncio.run(run()) == payload
    assert MAX_RESPONSE_BYTES == 8 * 1024 * 1024


def test_shared_client_caches_by_base_url_and_never_caches_an_injected_one() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"{}")

    async def run() -> tuple[httpx.AsyncClient, httpx.AsyncClient, httpx.AsyncClient, object]:
        injected = replay(httpx.MockTransport(handler))
        try:
            first = shared_client(base_url=BASE_URL)
            second = shared_client(base_url=BASE_URL)
            passed = shared_client(base_url=BASE_URL, client=injected)
            third = shared_client(base_url=BASE_URL)
            return first, second, third, passed
        finally:
            await close_shared_client()
            await injected.aclose()

    first, second, third, passed = asyncio.run(run())

    assert first is second is third
    assert isinstance(passed, httpx.AsyncClient)
    assert passed is not first


def test_the_shared_client_does_not_follow_redirects() -> None:
    async def run() -> bool:
        client = shared_client(base_url=BASE_URL)
        try:
            return client.follow_redirects
        finally:
            await close_shared_client()

    assert asyncio.run(run()) is False


def test_close_shared_client_closes_and_forgets_every_client() -> None:
    async def run() -> tuple[httpx.AsyncClient, httpx.AsyncClient]:
        first = shared_client(base_url=BASE_URL)
        await close_shared_client()
        second = shared_client(base_url="https://other.example.test")
        await close_shared_client()
        return first, second

    first, second = asyncio.run(run())

    assert first is not second
    assert first.is_closed
    assert second.is_closed


def test_a_cached_client_closed_by_a_caller_is_replaced_and_can_send() -> None:
    """Nothing else closes the pool, so a closed cache entry is replaced, not handed out."""

    async def run() -> tuple[httpx.AsyncClient, httpx.AsyncClient, bool]:
        first = shared_client(base_url=UNREACHABLE_URL)
        await first.aclose()
        second = shared_client(base_url=UNREACHABLE_URL)
        open_now = not second.is_closed
        try:
            await second.get(UNREACHABLE_URL)
        except RuntimeError as exc:
            raise AssertionError(f"a closed client was handed out: {exc}") from None
        except httpx.TransportError:
            # Reaching a transport is what proves the client it came from is open.
            pass
        finally:
            await close_shared_client()
        return first, second, open_now

    first, second, open_now = asyncio.run(run())

    assert second is not first
    assert first.is_closed
    assert open_now, "the replacement was already closed when it was cached"


def test_closing_the_shared_client_twice_leaves_the_next_call_usable() -> None:
    """A shutdown path may run twice; the next `shared_client` creates a fresh pool."""

    async def run() -> tuple[httpx.AsyncClient, bool]:
        shared_client(base_url=UNREACHABLE_URL)
        await close_shared_client()
        await close_shared_client()
        created = shared_client(base_url=UNREACHABLE_URL)
        open_now = not created.is_closed
        try:
            await created.get(UNREACHABLE_URL)
        except RuntimeError as exc:
            raise AssertionError(f"a closed client was handed out: {exc}") from None
        except httpx.TransportError:
            # Reaching a transport is what proves the client it came from is open.
            pass
        finally:
            await close_shared_client()
        return created, open_now

    created, open_now = asyncio.run(run())

    assert open_now, "the client after two closes was not usable"
    assert created.is_closed, "the test did not clean up the pool it created"


def test_a_non_positive_cap_is_refused() -> None:
    with pytest.raises(ValueError):
        shared_client(max_bytes=0)
