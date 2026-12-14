import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest

from pme.contracts import Refusal, Resolution
from pme.platform.clock import FakeClock
from pme.platform.retry import RetryPolicy
from pme.venues.polymarket.client import PolymarketClient
from pme.venues.polymarket.data import (
    MAX_BUCKET_S,
    MAX_SELECTOR_IDS,
    MAX_WINDOW_S,
    MIN_BUCKET_S,
    PriceHistoryResult,
    ResolutionResult,
    TokenResult,
    get_price_history,
    get_resolutions,
    get_tokens,
    price_history_query,
)
from pme.venues.polymarket.limits import Endpoint
from pme.venues.polymarket.parse import PricePoint, TokenMapping

FIXTURES = Path(__file__).parent / "fixtures"
DATA_URL = "https://data-api.polymarket.com"
TS_RECV_S = 1_765_791_600.123
FAST_POLICY = RetryPolicy(max_attempts=2, base_delay_s=0.001, max_delay_s=0.001)
JITTER_POLICY = RetryPolicy(max_attempts=3, base_delay_s=0.5, max_delay_s=30.0)

Handler = Callable[[httpx.Request], httpx.Response]


def fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


def error_response(name: str) -> httpx.Response:
    document = fixture(name)
    return httpx.Response(
        document["http_status"], headers=document["headers"], json=document["body"]
    )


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


@dataclass
class Wire:
    result: Any
    seen: list[httpx.Request]
    budget: RecordingBudget
    sleeps: Sleeps


def run(
    handler: Handler,
    call: Callable[[PolymarketClient, FakeClock], Awaitable[Any]],
    *,
    policy: RetryPolicy = FAST_POLICY,
) -> Wire:
    seen: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request)

    mock = httpx.AsyncClient(
        transport=httpx.MockTransport(record), base_url=DATA_URL, follow_redirects=False
    )
    budget = RecordingBudget()
    sleeps = Sleeps()
    clock = FakeClock(now=TS_RECV_S)

    async def go() -> Any:
        client = PolymarketClient(DATA_URL, budget, clock, client=mock, policy=policy, sleep=sleeps)
        try:
            return await call(client, clock)
        finally:
            await mock.aclose()

    return Wire(result=asyncio.run(go()), seen=seen, budget=budget, sleeps=sleeps)


def never(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"a refused call must not reach the transport: {request.url}")


def test_get_tokens_refuses_zero_and_two_selectors_before_a_request() -> None:
    with pytest.raises(ValueError, match="exactly one"):
        run(never, lambda client, clock: get_tokens(client, clock=clock))
    with pytest.raises(ValueError, match="exactly one"):
        run(
            never,
            lambda client, clock: get_tokens(
                client, clock=clock, token_ids=["1"], conditions=["0xabc"]
            ),
        )


def test_get_tokens_refuses_more_ids_than_one_request_may_carry() -> None:
    ids = ["1"] * (MAX_SELECTOR_IDS + 1)
    with pytest.raises(ValueError, match="chunk it"):
        run(never, lambda client, clock: get_tokens(client, clock=clock, token_ids=ids))


def test_get_tokens_sends_one_selector_and_parses_the_mappings() -> None:
    body = fixture("data_tokens_200.json")
    conditions = sorted({row["condition_id"] for row in body})

    wire = run(
        lambda request: httpx.Response(200, json=body),
        lambda client, clock: get_tokens(client, clock=clock, conditions=conditions),
    )

    request = wire.seen[0]
    assert request.url.path == "/v2/tokens"
    assert request.url.params.get_list("condition") == conditions
    assert "token_id" not in request.url.params
    result = wire.result
    assert isinstance(result, TokenResult)
    assert not isinstance(result.tokens, Refusal)
    assert all(isinstance(row, TokenMapping) for row in result.tokens)
    assert {row.condition_id for row in result.tokens} == set(conditions)


def test_get_resolutions_refuses_zero_and_two_selectors_before_a_request() -> None:
    with pytest.raises(ValueError, match="exactly one"):
        run(never, lambda client, clock: get_resolutions(client, clock=clock))
    with pytest.raises(ValueError, match="exactly one"):
        run(
            never,
            lambda client, clock: get_resolutions(
                client, clock=clock, condition="0xabc", event_id="30828"
            ),
        )


def test_get_resolutions_reads_the_settlement_and_the_69_sentinel() -> None:
    body = fixture("data_resolutions_200.json")

    wire = run(
        lambda request: httpx.Response(200, json=body),
        lambda client, clock: get_resolutions(client, clock=clock, condition=body["condition_id"]),
    )

    request = wire.seen[0]
    assert request.url.path == "/v2/resolutions"
    assert request.url.params["condition"] == body["condition_id"]
    result = wire.result
    assert isinstance(result, ResolutionResult)
    resolution = result.resolution
    assert isinstance(resolution, Resolution)
    assert resolution.proposed_price is None
    assert resolution.payouts_micro_usdc == tuple(body["payouts"])


def test_price_history_query_refuses_an_interval_beside_a_window() -> None:
    with pytest.raises(ValueError, match="send one"):
        price_history_query("123", interval="1d", start=1_000, end=2_000)


def test_price_history_query_refuses_neither_selector() -> None:
    with pytest.raises(ValueError, match="interval or both start and end"):
        price_history_query("123")


def test_price_history_query_refuses_half_a_window() -> None:
    with pytest.raises(ValueError, match="both start and end"):
        price_history_query("123", start=1_000)


def test_price_history_query_refuses_a_window_that_does_not_move_forward() -> None:
    with pytest.raises(ValueError, match="before"):
        price_history_query("123", start=2_000, end=1_000)


def test_price_history_query_refuses_an_interval_the_venue_does_not_document() -> None:
    with pytest.raises(ValueError, match="interval"):
        price_history_query("123", interval="5m")


def test_an_explicit_window_longer_than_fifteen_days_never_reaches_the_transport() -> None:
    with pytest.raises(ValueError, match="15 day"):
        run(
            never,
            lambda client, clock: get_price_history(
                client, clock=clock, token_id="123", start=0, end=MAX_WINDOW_S + 1
            ),
        )


@pytest.mark.parametrize("bucket", [MIN_BUCKET_S - 1, MAX_BUCKET_S + 1, 0, -60])
def test_an_out_of_range_bucket_never_reaches_the_transport(bucket: int) -> None:
    with pytest.raises(ValueError, match="bucket_seconds"):
        run(
            never,
            lambda client, clock: get_price_history(
                client, clock=clock, token_id="123", interval="1d", bucket_seconds=bucket
            ),
        )


def test_a_valid_history_query_reaches_the_transport_and_parses_the_points() -> None:
    body = fixture("data_prices_history_200.json")

    wire = run(
        lambda request: httpx.Response(200, json=body),
        lambda client, clock: get_price_history(
            client, clock=clock, token_id="123", interval="max", bucket_seconds=MAX_BUCKET_S
        ),
    )

    params = wire.seen[0].url.params
    assert wire.seen[0].url.path == "/v2/prices-history"
    assert params["token_id"] == "123"
    assert params["interval"] == "max"
    assert params["bucket_seconds"] == str(MAX_BUCKET_S)
    assert "start" not in params and "end" not in params
    result = wire.result
    assert isinstance(result, PriceHistoryResult)
    assert not isinstance(result.points, Refusal)
    assert all(isinstance(point, PricePoint) for point in result.points)
    assert len(result.points) == len(body["history"]) - 1
    assert body["history"][-1]["resolution_seconds"] == 0
    assert wire.budget.charges == [("/v2/prices-history", 1)]


def test_a_cursor_is_passed_through_exactly_as_given() -> None:
    cursor = "bWFya2V0K2Fib3ZlL3h5ej09"
    query = price_history_query("123", interval="1m", cursor=cursor)
    assert ("cursor", cursor) in query


def test_a_cursor_that_is_not_text_is_refused() -> None:
    with pytest.raises(ValueError, match="cursor"):
        price_history_query("123", interval="1m", cursor="ab\ncd")


def test_an_explicit_window_is_sent_as_the_two_bounds() -> None:
    query = price_history_query("123", start=1_000, end=2_000)
    assert query == (("token_id", "123"), ("start", "1000"), ("end", "2000"))


def test_a_410_from_the_retired_history_route_is_one_attempt() -> None:
    wire = run(
        lambda request: error_response("clob_prices_history_410.json"),
        lambda client, clock: get_price_history(client, clock=clock, token_id="123", interval="1d"),
    )

    assert len(wire.seen) == 1
    assert wire.result.response.status == 410
    assert wire.sleeps.delays == []
    assert isinstance(wire.result.points, Refusal)


def test_a_422_is_one_attempt_and_a_refusal_beside_the_status() -> None:
    wire = run(
        lambda request: error_response("gamma_offset_422.json"),
        lambda client, clock: get_price_history(client, clock=clock, token_id="123", interval="1d"),
    )

    assert len(wire.seen) == 1
    assert wire.result.response.status == 422
    assert wire.sleeps.delays == []
    assert isinstance(wire.result.points, Refusal)


def test_a_429_without_retry_after_draws_bounded_jitter_and_is_retried() -> None:
    body = fixture("data_prices_history_200.json")
    answers = iter(
        [error_response("polymarket_429_no_retry_after.json"), httpx.Response(200, json=body)]
    )

    wire = run(
        lambda request: next(answers),
        lambda client, clock: get_price_history(client, clock=clock, token_id="123", interval="1d"),
        policy=JITTER_POLICY,
    )

    assert len(wire.seen) == 2
    assert len(wire.sleeps.delays) == 1
    assert 0.0 <= wire.sleeps.delays[0] <= JITTER_POLICY.base_delay_s
    assert not isinstance(wire.result.points, Refusal)
