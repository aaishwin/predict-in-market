"""The Kalshi client: status decisions, the dual error shape, the retry loop and the bytes.

pytest-asyncio is not a dependency, so every async body runs through `asyncio.run`. The
transport is an `httpx.MockTransport` injected through `shared_client(client=...)`, which is
how the whole suite runs with no network: it records the requests so the query string, the
method and the signature headers can be asserted on the wire, not on a call log.

`RecordingBudget` stands in for the token bucket so the charges are assertable, and it can
advance a `FakeClock` per acquire: a real budget waits between attempts, so that is what
makes "a fresh timestamp per attempt" observable instead of a same-millisecond accident.
"""

import asyncio
import base64
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519

from pme.platform.clock import FakeClock
from pme.platform.http import MAX_RESPONSE_BYTES, ResponseTooLarge
from pme.platform.retry import RetryPolicy
from pme.platform.settings import settings
from pme.venues.kalshi.auth import (
    ACCESS_KEY_HEADER,
    ACCESS_SIGNATURE_HEADER,
    ACCESS_TIMESTAMP_HEADER,
    ClockSkew,
    Signer,
)
from pme.venues.kalshi.client import (
    Fail,
    KalshiClient,
    KalshiResponse,
    Retry,
    classify_status,
    decode_error,
    format_path,
    single_fetch_reason,
)
from pme.venues.kalshi.limits import (
    ENDPOINT_COSTS,
    MARKET_ORDERBOOK,
    MARKET_ORDERBOOKS,
    MARKETS,
    Endpoint,
)
from pme.venues.kalshi.pagination import ExhaustedReason

FIXTURES = Path(__file__).parent / "fixtures"
BASE_URL = "https://api.elections.kalshi.com/trade-api/v2"
# One retry costs 1 ms, so the retry cases stay free while still walking the schedule.
FAST_POLICY = RetryPolicy(max_attempts=2, base_delay_s=0.001, max_delay_s=0.001)
OK_BODY: dict[str, Any] = {"markets": []}

Handler = Callable[[httpx.Request], httpx.Response]


class RecordingBudget:
    """A `Budget` that records what was charged, and may move the clock per acquire."""

    def __init__(self, clock: FakeClock | None = None) -> None:
        self.charges: list[tuple[str, int]] = []
        self._clock = clock

    async def acquire(self, endpoint: Endpoint, items: int = 1) -> None:
        self.charges.append((endpoint.name, items))
        if self._clock is not None:
            self._clock.advance(1.0)


def ok(request: httpx.Request) -> httpx.Response:
    return httpx.Response(200, json=OK_BODY)


def fetch(
    handler: Handler,
    endpoint: Endpoint,
    *,
    budget: RecordingBudget | None = None,
    signer: Signer | None = None,
    clock: FakeClock | None = None,
    base_url: str = BASE_URL,
    max_bytes: int = MAX_RESPONSE_BYTES,
    **get_kwargs: Any,
) -> tuple[KalshiResponse, RecordingBudget, list[httpx.Request]]:
    """Run one `get` against a `MockTransport`: the result, the charges, the requests."""
    seen: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request)

    mock = httpx.AsyncClient(
        transport=httpx.MockTransport(record), base_url=base_url, follow_redirects=False
    )
    charges = budget if budget is not None else RecordingBudget()

    async def go() -> KalshiResponse:
        client = KalshiClient(
            base_url,
            charges,
            clock if clock is not None else FakeClock(),
            signer=signer,
            client=mock,
            policy=FAST_POLICY,
            max_bytes=max_bytes,
        )
        try:
            return await client.get(endpoint, **get_kwargs)
        finally:
            await mock.aclose()

    return asyncio.run(go()), charges, seen


# Case 1: every status reaches one decision, so a status added to the module has a case here.
def test_every_status_maps_to_one_decision() -> None:
    statuses = [200, 201, 204, 301, 302, 304, 400, 401, 403, 404, 409, 418, 429, 500, 503]
    for status in statuses:
        verdict = classify_status(status, None)
        assert verdict.status == status
        if 200 <= status < 300:
            assert isinstance(verdict, Fail)
            assert verdict.ok
        elif status in (429, 500, 503):
            assert isinstance(verdict, Retry)
        else:
            assert isinstance(verdict, Fail)
            assert not verdict.ok
            assert str(status) in verdict.reason
    assert "rate limited" in classify_status(429, None).reason


def test_a_401_names_the_clock_only_when_the_timestamp_expired() -> None:
    expired = classify_status(401, "header_timestamp_expired")
    credential = classify_status(401, "authentication_error")
    # Neither is retried: the answer will not change, and the operator action differs.
    assert isinstance(expired, Fail) and isinstance(credential, Fail)
    assert not expired.ok and not credential.ok
    assert "clock" in expired.reason
    assert "clock" not in credential.reason


# Case 2: both documented error body shapes, and a body that is not JSON.
def test_the_error_decoder_reads_both_documented_shapes() -> None:
    nested = (FIXTURES / "error_401_bogus_key.json").read_bytes()
    flat = json.dumps({"code": "bad_request", "message": "limit must be positive"}).encode()

    assert decode_error(nested, 401) == (
        "authentication_error",
        "We could not authenticate your request",
    )
    assert decode_error(flat, 400) == ("bad_request", "limit must be positive")
    assert decode_error(b"not json", 503) == (None, None)
    assert decode_error(b'{"error": "not an envelope"}', 400) == (None, None)


# Case 3: a 429 is retried with a fresh timestamp, a 400 is never retried.
def test_a_429_is_retried_with_a_fresh_timestamp() -> None:
    clock = FakeClock(now=1_700_000_000.0)
    signer = Signer("key-id", ed25519.Ed25519PrivateKey.generate(), clock)
    statuses = iter([429, 200])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(next(statuses), json=OK_BODY)

    result, budget, seen = fetch(
        handler,
        MARKETS,
        budget=RecordingBudget(clock),
        signer=signer,
        clock=clock,
        authenticated=True,
    )

    assert isinstance(result, KalshiResponse)
    assert result.status == 200
    assert result.payload == OK_BODY
    assert len(seen) == 2
    assert seen[0].headers[ACCESS_TIMESTAMP_HEADER] != seen[1].headers[ACCESS_TIMESTAMP_HEADER]
    assert budget.charges == [("/markets", 1), ("/markets", 1)]


def test_a_400_is_one_request_and_its_exact_bytes_are_handed_back() -> None:
    body = b'{"code":"bad_request","message":"limit must be positive"}'

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, content=body)

    result, budget, seen = fetch(handler, MARKETS)

    assert isinstance(result, KalshiResponse)
    assert result.status == 400
    assert result.raw == body
    assert len(seen) == 1
    assert budget.charges == [("/markets", 1)]


# Case 4: P6-D11, byte for byte, from a capture another task owns.
def test_raw_is_the_exact_bytes_the_venue_sent() -> None:
    body = (FIXTURES / "markets_limit_1.json").read_bytes()
    result, _budget, _seen = fetch(
        lambda request: httpx.Response(200, content=body), MARKETS, query={"limit": 1}
    )

    assert isinstance(result, KalshiResponse)
    assert result.raw == body
    assert result.payload == json.loads(body)
    # A re-serialisation of the decoded payload is a different byte string.
    assert json.dumps(result.payload).encode() != body


# Case 5: the budget is charged per attempt, and per item on the batch.
def test_the_budget_is_charged_per_attempt_and_per_item() -> None:
    _single, single_budget, _seen = fetch(ok, MARKETS)
    assert single_budget.charges == [("/markets", 1)]

    statuses = iter([429, 200])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(next(statuses), json={"orderbooks": []})

    batch, batch_budget, seen = fetch(
        handler, MARKET_ORDERBOOKS, query={"tickers": ("AAA", "BBB", "CCC")}, items=3
    )

    assert isinstance(batch, KalshiResponse)
    assert len(seen) == 2
    assert batch_budget.charges == [("/markets/orderbooks", 3), ("/markets/orderbooks", 3)]


# Case 6: repeated `tickers` in request order, on a GET, and an undercharged batch refused.
def test_a_batch_sends_repeated_tickers_in_request_order() -> None:
    _result, _budget, seen = fetch(
        lambda request: httpx.Response(200, json={"orderbooks": []}),
        MARKET_ORDERBOOKS,
        query={"tickers": ("AAA", "BBB")},
        items=2,
    )

    assert len(seen) == 1
    assert seen[0].method == "GET"
    assert seen[0].url.params.get_list("tickers") == ["AAA", "BBB"]
    assert "," not in str(seen[0].url)


def test_a_batch_that_undercharges_itself_is_refused_before_any_request() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"orderbooks": []})

    budget = RecordingBudget()
    with pytest.raises(ValueError, match="orderbooks"):
        fetch(
            handler,
            MARKET_ORDERBOOKS,
            budget=budget,
            query={"tickers": ("AAA", "BBB")},
            items=1,
        )
    assert requests == []
    assert budget.charges == []


# Case 7: the table clamps the page size, and a null limit is not sent at all.
def test_the_table_clamps_the_page_size_and_a_null_limit_is_not_sent() -> None:
    _result, _budget, clamped = fetch(ok, MARKETS, query={"limit": 5000})
    assert clamped[0].url.params["limit"] == "1000"

    _result, _budget, absent = fetch(ok, MARKETS, query={"limit": None})
    assert "limit" not in absent[0].url.params


# Case 8: `depth=0` means every level; an out-of-range depth never reaches the transport.
def test_depth_zero_means_every_level_and_depth_101_never_sends() -> None:
    _result, _budget, seen = fetch(
        ok, MARKET_ORDERBOOK, path_params={"ticker": "T"}, query={"depth": 0}
    )
    assert seen[0].url.params["depth"] == "0"

    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={})

    budget = RecordingBudget()
    with pytest.raises(ValueError, match="orderbook") as excinfo:
        fetch(
            handler,
            MARKET_ORDERBOOK,
            budget=budget,
            path_params={"ticker": "T"},
            query={"depth": 101},
        )
    assert "101" in str(excinfo.value)
    assert requests == []
    assert budget.charges == []


# Case 9: the configured base URL is the request URL, and the signed path keeps the prefix.
def test_the_settings_base_url_is_used_and_the_signed_path_keeps_the_prefix(tmp_path: Path) -> None:
    key = ed25519.Ed25519PrivateKey.generate()
    pem_path = tmp_path / "kalshi.pem"
    pem_path.write_bytes(
        key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
    )
    clock = FakeClock(now=1_700_000_000.0)
    signer = Signer.from_path("key-id", pem_path, clock)

    # A public market-data GET says so: a signer being configured does not sign it.
    _public, _b, public_seen = fetch(
        ok,
        MARKETS,
        signer=signer,
        clock=clock,
        base_url=settings.kalshi_api_url,
        authenticated=False,
    )
    _signed, _b2, signed_seen = fetch(
        ok,
        ENDPOINT_COSTS,
        signer=signer,
        clock=clock,
        base_url=settings.kalshi_api_url,
        authenticated=True,
    )

    assert str(public_seen[0].url).startswith(settings.kalshi_api_url)
    for header in (ACCESS_KEY_HEADER, ACCESS_TIMESTAMP_HEADER, ACCESS_SIGNATURE_HEADER):
        assert header not in public_seen[0].headers
        assert header in signed_seen[0].headers

    request = signed_seen[0]
    assert request.url.path == "/trade-api/v2/account/endpoint_costs"
    message = f"{request.headers[ACCESS_TIMESTAMP_HEADER]}GET{request.url.path}".encode()
    key.public_key().verify(base64.b64decode(request.headers[ACCESS_SIGNATURE_HEADER]), message)


# Case 10: the clock-skew guard fires from the response, and only for its own code.
def test_a_timestamp_401_raises_clock_skew_and_a_credential_401_is_returned() -> None:
    def expired(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"error": {"code": "header_timestamp_expired"}})

    with pytest.raises(ClockSkew):
        fetch(expired, MARKETS)

    credential = {"error": {"code": "authentication_error", "message": "not authenticated"}}
    result, _budget, seen = fetch(lambda request: httpx.Response(401, json=credential), MARKETS)
    assert isinstance(result, KalshiResponse)
    assert result.status == 401
    assert len(seen) == 1


# Case 11: an event_ticker-only or tickers-only request is one unpaged fetch.
def test_single_fetch_reason_names_the_unpaged_requests() -> None:
    assert single_fetch_reason({"event_ticker": "KX-1"}) is ExhaustedReason.SINGLE_FETCH
    assert single_fetch_reason({"tickers": ("A", "B")}) is ExhaustedReason.SINGLE_FETCH
    assert single_fetch_reason({"status": "open"}) is None


# Case 12: placeholder substitution, refusals that name the endpoint, and no path injection.
def test_format_path_fills_one_placeholder_and_refuses_the_rest() -> None:
    assert format_path(MARKET_ORDERBOOK, ticker="T") == "/markets/T/orderbook"

    with pytest.raises(ValueError, match="missing path parameter 'ticker'"):
        format_path(MARKET_ORDERBOOK)

    with pytest.raises(ValueError, match="would change the path"):
        format_path(MARKET_ORDERBOOK, ticker="T/../../account")


def test_a_path_parameter_that_would_change_the_route_is_refused() -> None:
    # `..` is the case a path shape cannot show: httpx normalises `/markets/../orderbook`
    # to `/orderbook`, which is a different endpoint than the one the caller named.
    for value in ("", ".", "..", "T/../..", "T?x=1", "T#frag", "%2e%2e", "T\\..", "T 1", "T\n1"):
        with pytest.raises(ValueError, match="would change the path") as excinfo:
            format_path(MARKET_ORDERBOOK, ticker=value)
        assert "ticker" in str(excinfo.value)
        assert MARKET_ORDERBOOK.name in str(excinfo.value)


# Case 13: the cap is enforced while reading, which is only true through `stream`.
def test_a_body_over_the_cap_raises_before_it_is_buffered() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, content=b"x" * 100)

    with pytest.raises(ResponseTooLarge):
        fetch(handler, MARKETS, max_bytes=10)
    assert len(requests) == 1


def test_a_non_json_body_keeps_its_status_and_its_bytes() -> None:
    # An empty payload with a non-2xx status means the body was not the documented shape;
    # the status and the bytes still reach the caller, so a 429 cannot read as maintenance.
    body = b"<html>slow down</html>"
    limited, budget, seen = fetch(lambda request: httpx.Response(429, content=body), MARKETS)
    assert isinstance(limited, KalshiResponse)
    assert limited.status == 429
    assert limited.payload == {}
    assert limited.raw == body
    # The retry schedule is spent, so the status is the answer and the caller decides.
    assert len(seen) == len(budget.charges) == 2

    ok_body = b"<html>maintenance</html>"
    maintenance, _budget, _seen = fetch(
        lambda request: httpx.Response(200, content=ok_body), MARKETS
    )
    assert isinstance(maintenance, KalshiResponse)
    assert maintenance.status == 200
    assert maintenance.payload == {}
    assert maintenance.raw == ok_body


def test_a_redirect_is_handed_back_with_its_location_and_never_followed() -> None:
    target = "https://elsewhere.example.test/trade-api/v2/markets"
    moved, _budget, seen = fetch(
        lambda request: httpx.Response(302, headers={"Location": target}), MARKETS
    )
    assert len(seen) == 1
    assert isinstance(moved, KalshiResponse)
    assert moved.status == 302
    assert moved.headers["location"] == target


def test_an_exhausted_retry_is_handed_back() -> None:
    spent, budget, seen = fetch(
        lambda request: httpx.Response(429, json={"code": "rate_limited"}), MARKETS
    )
    # The schedule is spent, so the status is the answer and the caller decides.
    assert isinstance(spent, KalshiResponse)
    assert spent.status == 429
    assert len(seen) == len(budget.charges) == 2


def test_an_authenticated_call_without_a_signer_fails_closed() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={})

    with pytest.raises(ValueError, match="Signer"):
        fetch(handler, ENDPOINT_COSTS, authenticated=True)
    assert requests == []


def test_a_configured_signer_does_not_sign_a_public_get_by_default() -> None:
    clock = FakeClock(now=1_700_000_000.0)
    signer = Signer("key-id", ed25519.Ed25519PrivateKey.generate(), clock)

    _public, _budget, seen = fetch(ok, MARKETS, signer=signer, clock=clock)

    assert len(seen) == 1
    for header in (ACCESS_KEY_HEADER, ACCESS_TIMESTAMP_HEADER, ACCESS_SIGNATURE_HEADER):
        assert header not in seen[0].headers


def test_a_query_value_that_is_not_an_integer_is_refused() -> None:
    with pytest.raises(ValueError, match="limit must be an integer"):
        fetch(ok, MARKETS, query={"limit": "many"})


def test_the_client_does_not_own_the_process_wide_pool() -> None:
    """No per-caller close: one pool serves every venue package (P6-D9).

    A `close()` on this class tore down the transport a sibling `KalshiClient` was still
    using, so a caller could kill another caller's requests. Shutdown belongs to
    `platform.http.close_shared_client()`.
    """
    assert not hasattr(KalshiClient, "close")
