import asyncio
import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from prometheus_client import REGISTRY

from pme.platform.clock import FakeClock
from pme.platform.http import MAX_RESPONSE_BYTES, ResponseTooLarge
from pme.platform.metrics import http_429_total, http_request_duration_ms
from pme.platform.retry import RetryPolicy
from pme.venues.polymarket.client import (
    Envelope,
    Fail,
    PolymarketClient,
    Retry,
    VenueResponse,
    check_path,
    classify_status,
    decode_envelope,
    route_label,
    wire_query,
)
from pme.venues.polymarket.limits import (
    CLOB_BOOK,
    CLOB_BOOKS,
    CLOB_PRICE,
    DATA_PRICES_HISTORY,
    GAMMA_MARKETS,
    Endpoint,
)

BASE_URL = "https://gamma-api.polymarket.com"
FAST_POLICY = RetryPolicy(max_attempts=2, base_delay_s=0.001, max_delay_s=0.001)
JITTER_POLICY = RetryPolicy(max_attempts=3, base_delay_s=0.5, max_delay_s=30.0)
OK_BODY: dict[str, Any] = {"markets": []}

Handler = Callable[[httpx.Request], httpx.Response]


class RecordingBudget:
    def __init__(self) -> None:
        self.charges: list[tuple[str, int]] = []

    async def acquire(self, endpoint: Endpoint, items: int = 1) -> None:
        self.charges.append((endpoint.name, items))


class Sleeps:
    def __init__(self) -> None:
        self.delays: list[float] = []

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)


def fetch(
    handler: Handler,
    endpoint: Endpoint,
    *,
    budget: RecordingBudget | None = None,
    policy: RetryPolicy = FAST_POLICY,
    max_bytes: int = MAX_RESPONSE_BYTES,
    base_url: str = BASE_URL,
    **request_kwargs: Any,
) -> tuple[VenueResponse, RecordingBudget, list[httpx.Request], Sleeps]:
    seen: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request)

    mock = httpx.AsyncClient(
        transport=httpx.MockTransport(record), base_url=base_url, follow_redirects=False
    )
    charges = budget if budget is not None else RecordingBudget()
    sleeps = Sleeps()
    path = request_kwargs.pop("path", endpoint.name)

    async def go() -> VenueResponse:
        client = PolymarketClient(
            base_url,
            charges,
            FakeClock(),
            client=mock,
            policy=policy,
            max_bytes=max_bytes,
            sleep=sleeps,
        )
        try:
            return await client.request(endpoint, path=path, **request_kwargs)
        finally:
            await mock.aclose()

    return asyncio.run(go()), charges, seen, sleeps


def ok(request: httpx.Request) -> httpx.Response:
    return httpx.Response(200, json=OK_BODY)


def test_every_status_maps_to_one_decision() -> None:
    statuses = [100, 200, 201, 204, 301, 302, 304, 400, 401, 403, 404, 409, 418, 425, 429, 500]
    statuses += [502, 503, 504, 599]
    for status in statuses:
        verdict = classify_status(status, None)
        assert verdict.status == status
        if 200 <= status < 300:
            assert isinstance(verdict, Fail)
            assert verdict.ok
        elif status in (425, 429) or 500 <= status < 600:
            assert isinstance(verdict, Retry)
            assert str(status) in verdict.reason
        else:
            assert isinstance(verdict, Fail)
            assert not verdict.ok
            assert str(status) in verdict.reason
    assert "restarting" in classify_status(425, None).reason
    assert "throttled" in classify_status(429, None).reason


def test_a_permanent_refusal_names_the_operator_fix() -> None:
    assert "retired" in classify_status(410, None).reason
    assert "range" in classify_status(422, None).reason
    assert "POST-body" in classify_status(400, None).reason
    assert "POST-body" in classify_status(405, None).reason


def test_the_decoder_reads_data_envelopes_and_never_raises() -> None:
    body = json.dumps(
        {
            "error": "no market for token",
            "code": "token_not_found",
            "parameter": "token_id",
            "retryable": False,
            "trace_id": "abc123",
        }
    ).encode()
    assert decode_envelope(body) == Envelope(
        error="no market for token",
        code="token_not_found",
        parameter="token_id",
        retryable=False,
        trace_id="abc123",
    )
    assert decode_envelope(b"<html>bad gateway</html>") is None
    assert decode_envelope(b"[1, 2, 3]") is None
    assert decode_envelope(b'{"markets": []}') is None
    assert decode_envelope(b'{"retryable": "yes"}') is None


def test_a_data_refusal_repeats_the_venues_own_words() -> None:
    body = json.dumps({"code": "bad_parameter", "parameter": "condition", "retryable": False})
    verdict = classify_status(400, decode_envelope(body.encode()))
    assert isinstance(verdict, Fail)
    assert not verdict.ok
    assert "bad_parameter" in verdict.reason
    assert "condition" in verdict.reason
    assert "non-retryable" in verdict.reason


def test_a_425_with_retry_after_waits_at_least_the_header_value() -> None:
    statuses = iter([425, 200])

    def handler(request: httpx.Request) -> httpx.Response:
        if next(statuses) == 425:
            return httpx.Response(425, headers={"Retry-After": "5"}, json={})
        return httpx.Response(200, json=OK_BODY)

    result, budget, seen, sleeps = fetch(handler, CLOB_BOOK)

    assert isinstance(result, VenueResponse)
    assert result.status == 200
    assert len(seen) == 2
    assert len(sleeps.delays) == 1
    assert sleeps.delays[0] >= 5.0
    assert budget.charges == [("/book", 1), ("/book", 1)]


def test_a_425_without_a_header_falls_back_to_the_bounded_schedule() -> None:
    statuses = iter([425, 200])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(next(statuses), json=OK_BODY)

    _result, _budget, seen, sleeps = fetch(handler, CLOB_BOOK, policy=JITTER_POLICY)

    assert len(seen) == 2
    assert 0.0 <= sleeps.delays[0] <= JITTER_POLICY.base_delay_s


def test_a_retry_after_of_zero_means_retry_now_rather_than_jitter() -> None:
    statuses = iter([429, 200])

    def handler(request: httpx.Request) -> httpx.Response:
        if next(statuses) == 429:
            return httpx.Response(429, headers={"Retry-After": "0"}, json={})
        return httpx.Response(200, json=OK_BODY)

    _result, _budget, seen, sleeps = fetch(handler, CLOB_BOOK, policy=JITTER_POLICY)

    assert len(seen) == 2
    assert sleeps.delays == [0.0]


def test_a_429_without_a_header_draws_jitter_within_the_first_ceiling() -> None:
    statuses = iter([429, 200])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(next(statuses), json=OK_BODY)

    result, _budget, seen, sleeps = fetch(handler, CLOB_BOOK, policy=JITTER_POLICY)

    assert result.status == 200
    assert len(seen) == 2
    assert len(sleeps.delays) == 1
    assert 0.0 <= sleeps.delays[0] <= JITTER_POLICY.base_delay_s


def test_a_429_honours_retry_after_when_the_venue_sends_one() -> None:
    statuses = iter([429, 200])

    def handler(request: httpx.Request) -> httpx.Response:
        if next(statuses) == 429:
            return httpx.Response(429, headers={"Retry-After": "2"}, json={})
        return httpx.Response(200, json=OK_BODY)

    _result, _budget, seen, sleeps = fetch(handler, CLOB_BOOK, policy=JITTER_POLICY)

    assert len(seen) == 2
    assert sleeps.delays == [2.0]


@pytest.mark.parametrize("status", [400, 405, 410, 422])
def test_a_permanent_refusal_is_one_attempt(status: int) -> None:
    body = b'{"error": "refused"}'

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, content=body)

    result, budget, seen, sleeps = fetch(handler, CLOB_BOOK)

    assert result.status == status
    assert result.raw == body
    assert len(seen) == 1
    assert budget.charges == [("/book", 1)]
    assert sleeps.delays == []


def test_a_data_error_envelope_that_says_retryable_false_is_one_attempt() -> None:
    body = json.dumps(
        {"code": "unknown_token", "parameter": "token_id", "retryable": False, "trace_id": "t1"}
    ).encode()

    result, budget, seen, sleeps = fetch(
        lambda request: httpx.Response(400, content=body), DATA_PRICES_HISTORY
    )

    assert result.status == 400
    assert result.payload["retryable"] is False
    assert len(seen) == 1
    assert budget.charges == [("/v2/prices-history", 1)]
    assert sleeps.delays == []


def test_a_5xx_retries_and_then_succeeds() -> None:
    statuses = iter([503, 200])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(next(statuses), json=OK_BODY)

    result, budget, seen, sleeps = fetch(handler, CLOB_BOOK)

    assert result.status == 200
    assert result.payload == OK_BODY
    assert len(seen) == 2
    assert len(sleeps.delays) == 1
    assert budget.charges == [("/book", 1), ("/book", 1)]


def test_raw_is_the_exact_bytes_and_an_html_body_keeps_its_status() -> None:
    body = b'{"markets": [ ],  "next_cursor": "abc"}'
    result, _budget, _seen, _sleeps = fetch(
        lambda request: httpx.Response(200, content=body), GAMMA_MARKETS
    )
    assert result.raw == body
    assert result.payload == json.loads(body)
    assert json.dumps(result.payload).encode() != body

    html = b"<html>maintenance</html>"
    degraded, _budget, _seen, _sleeps = fetch(
        lambda request: httpx.Response(200, content=html), GAMMA_MARKETS
    )
    assert degraded.status == 200
    assert degraded.payload == {}
    assert degraded.raw == html


def test_a_redirect_is_handed_back_with_its_location_and_never_followed() -> None:
    target = "https://elsewhere.example.test/markets"
    moved, _budget, seen, _sleeps = fetch(
        lambda request: httpx.Response(302, headers={"Location": target}), GAMMA_MARKETS
    )
    assert len(seen) == 1
    assert moved.status == 302
    assert moved.headers["location"] == target


def test_an_exhausted_schedule_hands_the_last_status_back() -> None:
    spent, budget, seen, sleeps = fetch(lambda request: httpx.Response(429, json={}), CLOB_BOOK)
    assert spent.status == 429
    assert len(seen) == len(budget.charges) == 2
    assert len(sleeps.delays) == 1


def test_a_429_increments_the_venue_rate_limit_counter() -> None:
    before = REGISTRY.get_sample_value("http_429_total", {"venue": "polymarket"}) or 0.0

    statuses = iter([429, 200])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(next(statuses), json=OK_BODY)

    fetch(handler, CLOB_BOOK)

    after = REGISTRY.get_sample_value("http_429_total", {"venue": "polymarket"}) or 0.0
    assert after - before == 1.0


def test_the_duration_route_label_is_namespaced_away_from_the_api_routes() -> None:
    fetch(ok, GAMMA_MARKETS)

    labels = [
        sample.labels["route"]
        for metric in REGISTRY.collect()
        if metric.name.startswith("http_request_duration_ms")
        for sample in metric.samples
        if "route" in sample.labels and "polymarket" in sample.labels["route"]
    ]

    assert "polymarket:gamma:/markets" in labels
    assert route_label(GAMMA_MARKETS) == "polymarket:gamma:/markets"
    for label in labels:
        assert not label.startswith("/"), label


def test_the_method_label_is_a_verb_the_api_label_set_carries() -> None:
    fetch(ok, GAMMA_MARKETS)
    count = REGISTRY.get_sample_value(
        "http_request_duration_ms_count",
        {"route": "polymarket:gamma:/markets", "method": "GET"},
    )
    assert count is not None
    assert count >= 1.0


def test_a_failed_exchange_is_still_measured_and_still_raises() -> None:

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("no route to host", request=request)

    before = REGISTRY.get_sample_value(
        "http_request_duration_ms_count",
        {"route": "polymarket:gamma:/markets", "method": "GET"},
    )
    with pytest.raises(httpx.ConnectError):
        fetch(handler, GAMMA_MARKETS)

    after = REGISTRY.get_sample_value(
        "http_request_duration_ms_count",
        {"route": "polymarket:gamma:/markets", "method": "GET"},
    )
    assert (after or 0.0) - (before or 0.0) == 1.0


def test_a_batch_over_the_id_cap_never_touches_a_socket_or_the_budget() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"books": []})

    budget = RecordingBudget()
    with pytest.raises(ValueError, match="chunk it"):
        fetch(handler, CLOB_BOOKS, budget=budget, body={"ids": ["1", "2"]}, items=501)
    assert requests == []
    assert budget.charges == []


def test_a_post_body_is_sent_as_given_and_bounded_by_the_endpoint() -> None:
    ids = [{"token_id": "0xabc", "side": "BUY"}, {"token_id": "0xdef", "side": "BUY"}]
    result, budget, seen, _sleeps = fetch(
        lambda request: httpx.Response(200, json={"books": []}),
        CLOB_BOOKS,
        body={"ids": ids},
        items=2,
        base_url="https://clob.polymarket.com",
    )

    assert result.status == 200
    assert len(seen) == 1
    assert seen[0].method == "POST"
    assert json.loads(seen[0].content) == {"ids": ids}
    assert budget.charges == [("/books", 2)]


def test_a_get_to_the_batch_route_is_sent_so_the_venues_own_refusal_is_recorded() -> None:
    result, budget, seen, _sleeps = fetch(
        lambda request: httpx.Response(405, content=b"Method Not Allowed"),
        CLOB_BOOKS,
        base_url="https://clob.polymarket.com",
    )

    assert result.status == 405
    assert len(seen) == 1
    assert seen[0].method == "GET"
    assert budget.charges == [("/books", 1)]


def test_a_body_on_a_get_route_is_refused_before_a_socket_opens() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json=OK_BODY)

    budget = RecordingBudget()
    with pytest.raises(ValueError, match="GET route"):
        fetch(handler, GAMMA_MARKETS, budget=budget, body={"markets": []})
    assert requests == []
    assert budget.charges == []


def test_a_body_over_the_response_cap_raises_before_it_is_buffered() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, content=b"x" * 100)

    with pytest.raises(ResponseTooLarge):
        fetch(handler, GAMMA_MARKETS, max_bytes=10)
    assert len(requests) == 1


def test_a_repeatable_query_parameter_keeps_its_order() -> None:
    _result, _budget, seen, _sleeps = fetch(
        ok,
        CLOB_PRICE,
        query=(("token_id", "aaa"), ("token_id", "bbb")),
        base_url="https://clob.polymarket.com",
    )
    assert seen[0].url.params.get_list("token_id") == ["aaa", "bbb"]


def test_wire_query_reads_a_mapping_and_a_sequence_and_drops_a_null() -> None:
    assert wire_query(GAMMA_MARKETS, {"limit": 5000, "cursor": None, "closed": "true"}) == (
        ("limit", "100"),
        ("closed", "true"),
    )
    assert wire_query(GAMMA_MARKETS, (("token_id", "aaa"), ("token_id", "bbb"))) == (
        ("token_id", "aaa"),
        ("token_id", "bbb"),
    )
    assert wire_query(GAMMA_MARKETS, []) == ()
    assert wire_query(GAMMA_MARKETS, {}) == ()
    assert wire_query(GAMMA_MARKETS, {"ids": ["a", "b"], "limit": 3}) == (
        ("ids", "a"),
        ("ids", "b"),
        ("limit", "3"),
    )


@pytest.mark.parametrize("value", ["many", True, 1.5, ["1"]])
def test_wire_query_refuses_a_limit_that_is_not_an_integer(value: object) -> None:
    with pytest.raises(ValueError, match="limit must be an integer"):
        wire_query(GAMMA_MARKETS, {"limit": value})  # type: ignore[dict-item]


def test_wire_query_refuses_a_non_positive_limit_and_clamps_a_large_one() -> None:
    with pytest.raises(ValueError, match="a page size of 0 is not positive"):
        wire_query(GAMMA_MARKETS, {"limit": 0})

    assert wire_query(GAMMA_MARKETS, {"limit": 250}) == (("limit", "100"),)


def test_a_mapping_query_drops_a_null_and_clamps_the_page_size() -> None:
    _result, _budget, clamped, _sleeps = fetch(ok, GAMMA_MARKETS, query={"limit": 5000})
    assert clamped[0].url.params["limit"] == "100"

    _result, _budget, absent, _sleeps = fetch(ok, GAMMA_MARKETS, query={"limit": None})
    assert "limit" not in absent[0].url.params

    with pytest.raises(ValueError, match="limit must be an integer"):
        fetch(ok, GAMMA_MARKETS, query={"limit": "many"})


def test_a_path_that_would_change_the_route_is_refused() -> None:
    assert check_path("/markets/123") == "/markets/123"
    for path in (
        "markets",
        "/markets/../orderbook",
        "/markets/./123",
        "/markets/123?x=1",
        "/markets/123#frag",
        "/markets//123",
        "//markets/123",
        "/markets/%2e%2e",
        "/markets/12 3",
        "/markets/12\n3",
        "/markets/12\\3",
    ):
        with pytest.raises(ValueError, match="path"):
            check_path(path)


def test_a_path_that_could_reach_another_route_never_reaches_the_transport() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json=OK_BODY)

    budget = RecordingBudget()
    with pytest.raises(ValueError, match="would change the route"):
        fetch(handler, GAMMA_MARKETS, budget=budget, path="/markets/../events")
    assert requests == []
    assert budget.charges == []


def test_the_client_does_not_own_the_process_wide_pool() -> None:
    assert not hasattr(PolymarketClient, "close")


def test_the_venue_rate_limit_counter_exists_for_the_alert() -> None:
    assert http_429_total.labels(venue="polymarket") is not None
    assert http_request_duration_ms.labels(route="polymarket:clob:/book", method="GET") is not None


def test_a_zero_max_bytes_is_refused_before_any_request() -> None:
    budget = RecordingBudget()

    with pytest.raises(ValueError) as caught:
        PolymarketClient(BASE_URL, budget, FakeClock(), max_bytes=0, sleep=Sleeps())

    assert str(caught.value) == "max_bytes must be positive"
    assert budget.charges == []


@pytest.mark.parametrize("max_bytes", [-1, -10_000])
def test_a_negative_max_bytes_is_refused_with_the_same_value_error(max_bytes: int) -> None:
    budget = RecordingBudget()

    with pytest.raises(ValueError) as caught:
        PolymarketClient(BASE_URL, budget, FakeClock(), max_bytes=max_bytes, sleep=Sleeps())

    assert str(caught.value) == "max_bytes must be positive"
    assert budget.charges == []


def test_a_one_byte_max_bytes_is_the_smallest_accepted_cap() -> None:
    client = PolymarketClient(BASE_URL, RecordingBudget(), FakeClock(), max_bytes=1, sleep=Sleeps())

    assert isinstance(client, PolymarketClient)
