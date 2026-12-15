import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest

from pme.contracts import MarketVersion, ReasonCode, Refusal
from pme.platform.clock import FakeClock
from pme.platform.pagination import Done, ExhaustedReason, canonical_query
from pme.platform.retry import RetryPolicy
from pme.venues.polymarket.client import PolymarketClient
from pme.venues.polymarket.gamma import (
    MAX_OFFSET,
    EventPage,
    MarketPage,
    PageRefused,
    get_event,
    get_market,
    list_events_keyset,
    list_markets,
    list_markets_keyset,
)
from pme.venues.polymarket.limits import GAMMA_MARKETS_KEYSET, Endpoint
from pme.venues.polymarket.parse import EventMarket, PolymarketEvent, Tradability

FIXTURES = Path(__file__).parent / "fixtures"
GAMMA_URL = "https://gamma-api.polymarket.com"
TS_RECV_S = 1_765_791_600.123
FAST_POLICY = RetryPolicy(max_attempts=2, base_delay_s=0.001, max_delay_s=0.001)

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
        transport=httpx.MockTransport(record), base_url=GAMMA_URL, follow_redirects=False
    )
    budget = RecordingBudget()
    sleeps = Sleeps()
    clock = FakeClock(now=TS_RECV_S)

    async def go() -> Any:
        client = PolymarketClient(
            GAMMA_URL, budget, clock, client=mock, policy=policy, sleep=sleeps
        )
        try:
            return await call(client, clock)
        finally:
            await mock.aclose()

    return Wire(result=asyncio.run(go()), seen=seen, budget=budget, sleeps=sleeps)


def never(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"a refused call must not reach the transport: {request.url}")


async def collect_markets(client: PolymarketClient, clock: FakeClock) -> list[MarketPage]:
    return [page async for page in list_markets_keyset(client, clock=clock)]


async def collect_events(client: PolymarketClient, clock: FakeClock) -> list[EventPage]:
    return [page async for page in list_events_keyset(client, clock=clock)]


def test_the_keyset_walk_crosses_offset_2000_and_ends_on_the_terminal_page() -> None:
    page = fixture("gamma_markets_keyset_200.json")
    terminal = fixture("gamma_markets_keyset_terminal_200.json")
    total = 21

    def handler(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("after_cursor")
        index = 0 if cursor is None else int(cursor.removeprefix("c"))
        if index == total - 1:
            return httpx.Response(200, json=terminal)
        markets = [
            {**market, "id": f"p{index}-{position}"}
            for position, market in enumerate(page["markets"])
        ]
        return httpx.Response(200, json={"markets": markets, "next_cursor": f"c{index + 1}"})

    wire = run(handler, collect_markets)
    pages = wire.result

    assert len(pages) == total
    for index, filled in enumerate(pages[:-1]):
        assert filled.terminal is None
        assert filled.ids == (f"p{index}-0", f"p{index}-1")
        assert filled.next_cursor == f"c{index + 1}"
    last = pages[-1]
    assert isinstance(last.terminal, Done)
    assert last.terminal.exhausted_reason is ExhaustedReason.CURSOR_EMPTY
    assert [item.venue_market_id for item in last.items if isinstance(item, MarketVersion)] == [
        terminal["markets"][0]["id"]
    ]

    cursors = [request.url.params.get("after_cursor") for request in wire.seen]
    assert cursors == [None] + [f"c{index}" for index in range(1, total)]
    for request in wire.seen:
        assert request.url.path == GAMMA_MARKETS_KEYSET.name == "/markets/keyset"
        assert "cursor" not in request.url.params
        assert "offset" not in request.url.params
        assert request.url.params["limit"] == "100"
        assert "active" not in request.url.params
        assert "archived" not in request.url.params
    assert wire.budget.charges == [("/markets/keyset", 1)] * total


def test_an_absent_and_an_empty_next_cursor_both_end_the_walk() -> None:
    terminal = fixture("gamma_markets_keyset_terminal_200.json")
    for body in (terminal, {**terminal, "next_cursor": ""}):

        def handler(request: httpx.Request, body: dict[str, Any] = body) -> httpx.Response:
            return httpx.Response(200, json=body)

        wire = run(handler, collect_markets)
        assert len(wire.seen) == 1
        assert len(wire.result) == 1
        page = wire.result[0]
        assert isinstance(page.terminal, Done)
        assert page.terminal.exhausted_reason is ExhaustedReason.CURSOR_EMPTY


def test_an_empty_page_with_a_cursor_does_not_end_the_walk() -> None:
    terminal = fixture("gamma_markets_keyset_terminal_200.json")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("after_cursor"):
            return httpx.Response(200, json=terminal)
        return httpx.Response(200, json={"markets": [], "next_cursor": "c1"})

    wire = run(handler, collect_markets)

    assert len(wire.seen) == 2
    assert wire.result[0].items == ()
    assert wire.result[0].terminal is None
    assert isinstance(wire.result[-1].terminal, Done)


def test_a_refused_page_mid_walk_ends_the_walk_with_its_status() -> None:
    markets = fixture("gamma_markets_keyset_terminal_200.json")["markets"]
    answered: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        answered.append(1)
        if len(answered) == 1:
            return httpx.Response(200, json={"markets": markets, "next_cursor": "c1"})
        return error_response("gamma_offset_422.json")

    wire = run(handler, collect_markets)

    assert len(wire.seen) == 2
    assert wire.sleeps.delays == []
    refused = wire.result[-1].terminal
    assert isinstance(refused, PageRefused)
    assert refused.status == 422
    assert wire.result[-1].items == ()


def test_a_non_object_element_refuses_only_itself() -> None:
    good = fixture("gamma_markets_keyset_200.json")["markets"][1]
    terminal = fixture("gamma_markets_keyset_terminal_200.json")
    body = {"markets": [None, "text", 42, [], good], "next_cursor": "c1"}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("after_cursor"):
            return httpx.Response(200, json=terminal)
        return httpx.Response(200, json=body)

    wire = run(handler, collect_markets)

    page = wire.result[0]
    assert len(page.items) == 5
    refusals, parsed = page.items[:-1], page.items[-1]
    for refusal in refusals:
        assert isinstance(refusal, Refusal)
        assert refusal.reason is ReasonCode.TICK_OFF_GRID
    assert [refusal.detail for refusal in refusals] == [
        "markets[0] is a NoneType, not an object",
        "markets[1] is a str, not an object",
        "markets[2] is a int, not an object",
        "markets[3] is a list, not an object",
    ]
    assert isinstance(parsed, MarketVersion)
    assert parsed.venue_market_id == good["id"]
    assert page.terminal is None
    assert len(wire.seen) == 2
    assert isinstance(wire.result[-1].terminal, Done)


def test_one_bad_market_does_not_abort_the_page() -> None:
    good, bad = fixture("gamma_markets_keyset_200.json")["markets"]
    below_tick = "0.0000004113679809846114013590098187297978"
    broken = {**bad, "outcomePrices": json.dumps([below_tick, "0.99"])}
    body = {"markets": [good, broken], "next_cursor": ""}

    wire = run(lambda request: httpx.Response(200, json=body), collect_markets)

    assert len(wire.result) == 1
    page = wire.result[0]
    assert len(page.items) == 2
    first, second = page.items
    assert isinstance(first, MarketVersion)
    assert first.venue_market_id == good["id"]
    assert isinstance(second, Refusal)
    assert second.reason is ReasonCode.PRICE_BELOW_TICK
    assert page.terminal is not None


def test_a_cursor_that_stops_advancing_ends_the_walk_as_a_stall() -> None:
    markets = fixture("gamma_markets_keyset_terminal_200.json")["markets"]
    body = {"markets": markets, "next_cursor": "c1"}

    wire = run(lambda request: httpx.Response(200, json=body), collect_markets)

    assert len(wire.seen) == 2
    assert wire.result[-1].terminal is not None
    assert "stalled" in str(wire.result[-1].terminal)


def test_an_offset_above_the_cap_is_refused_before_a_socket_opens() -> None:
    with pytest.raises(ValueError, match="offset"):
        run(
            never,
            lambda client, clock: list_markets(client, clock=clock, offset=MAX_OFFSET + 1),
        )


def test_a_negative_offset_is_refused_locally_too() -> None:
    with pytest.raises(ValueError, match="offset"):
        run(never, lambda client, clock: list_markets(client, clock=clock, offset=-1))


@pytest.mark.parametrize("closed", ["true", "false", 1, 0, "yes"])
def test_a_closed_filter_that_is_not_a_json_boolean_is_refused_locally(
    closed: object,
) -> None:
    with pytest.raises(ValueError, match="closed is a JSON boolean filter"):
        run(
            never,
            lambda client, clock: list_markets(
                client,
                clock=clock,
                closed=closed,  # type: ignore[arg-type]
            ),
        )


def test_a_false_closed_filter_is_sent_as_the_literal_false_with_no_limit() -> None:
    wire = run(
        lambda request: httpx.Response(200, json=fixture("gamma_markets_200.json")),
        lambda client, clock: list_markets(client, clock=clock, closed=False),
    )

    assert dict(wire.seen[0].url.params) == {"offset": "0", "closed": "false"}


def test_the_offset_page_sends_closed_and_never_the_dropped_state_filters() -> None:
    wire = run(
        lambda request: httpx.Response(200, json=fixture("gamma_markets_200.json")),
        lambda client, clock: list_markets(client, clock=clock, offset=100, limit=500, closed=True),
    )
    params = wire.seen[0].url.params

    assert wire.seen[0].url.path == "/markets"
    assert params["offset"] == "100"
    assert params["limit"] == "100"
    assert params["closed"] == "true"
    assert "active" not in params
    assert "archived" not in params
    assert len(wire.result.items) == 1
    assert isinstance(wire.result.items[0], MarketVersion)


def test_a_422_on_the_offset_route_is_one_attempt_and_one_refusal() -> None:
    wire = run(
        lambda request: error_response("gamma_offset_422.json"),
        lambda client, clock: list_markets(client, clock=clock, offset=MAX_OFFSET),
    )

    assert len(wire.seen) == 1
    assert wire.sleeps.delays == []
    assert wire.result.response.status == 422
    assert len(wire.result.items) == 1
    assert isinstance(wire.result.items[0], Refusal)


def test_get_market_fetches_one_market_by_key() -> None:
    market = fixture("gamma_market_single_200.json")
    wire = run(
        lambda request: httpx.Response(200, json=market),
        lambda client, clock: get_market(client, clock=clock, market_id=market["id"]),
    )

    assert wire.seen[0].url.path == f"/markets/{market['id']}"
    item = wire.result.items[0]
    assert isinstance(item, MarketVersion)
    assert item.venue_market_id == market["id"]
    assert wire.budget.charges == [("/markets/{id}", 1)]


def test_get_event_fetches_one_event_and_parses_its_nested_markets() -> None:
    event = fixture("gamma_events_200.json")[0]
    wire = run(
        lambda request: httpx.Response(200, json=event),
        lambda client, clock: get_event(client, clock=clock, event_id=event["id"]),
    )

    assert wire.seen[0].url.path == f"/events/{event['id']}"
    parsed = wire.result.events[0]
    assert isinstance(parsed, PolymarketEvent)
    assert parsed.event_id == event["id"]
    assert wire.result.markets, "the event carries nested markets for the discovery list"
    for market in wire.result.markets:
        assert isinstance(market, EventMarket)
        assert market.tradability.tradability is Tradability.INCOMPLETE


@pytest.mark.parametrize("value", ["", "abc", "../events", "12/34", "1 ", "1\n2", "%2e%2e"])
def test_an_id_that_is_not_decimal_digits_never_reaches_the_transport(value: str) -> None:
    with pytest.raises(ValueError, match="digits"):
        run(never, lambda client, clock: get_market(client, clock=clock, market_id=value))


def test_the_events_walk_parses_each_event_and_flattens_its_markets() -> None:
    event = fixture("gamma_events_200.json")[0]
    first = {"events": [event], "next_cursor": "e1"}
    last = {"events": [{**event, "id": "30829"}]}

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=last if request.url.params.get("after_cursor") else first)

    wire = run(handler, collect_events)
    pages = wire.result

    assert [request.url.path for request in wire.seen] == ["/events/keyset"] * 2
    assert len(pages) == 2
    assert pages[0].terminal is None
    assert isinstance(pages[0].events[0], PolymarketEvent)
    assert len(pages[0].markets) == len(event["markets"])
    assert pages[0].ids == (event["id"],)
    assert pages[0].next_cursor == "e1"
    assert isinstance(pages[1].terminal, Done)
    assert pages[1].events[0].event_id == "30829"
    assert pages[1].next_cursor is None


def test_a_resumed_walk_sends_the_saved_cursor_as_after_cursor() -> None:
    markets = fixture("gamma_markets_keyset_200.json")["markets"]
    first = {"markets": [{**markets[0], "id": "r1"}], "next_cursor": "c-next"}
    last = {"markets": [{**markets[1], "id": "r2"}]}

    async def resumed(client: PolymarketClient, clock: FakeClock) -> list[MarketPage]:
        return [page async for page in list_markets_keyset(client, clock=clock, cursor="saved")]

    def handler(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("after_cursor")
        if cursor == "saved":
            return httpx.Response(200, json=first)
        if cursor == "c-next":
            return httpx.Response(200, json=last)
        raise AssertionError(f"unexpected after_cursor {cursor!r}")

    wire = run(handler, resumed)
    pages = wire.result

    assert [request.url.params.get("after_cursor") for request in wire.seen] == [
        "saved",
        "c-next",
    ]
    assert all("cursor" not in request.url.params for request in wire.seen)
    assert [page.ids for page in pages] == [("r1",), ("r2",)]
    assert [page.next_cursor for page in pages] == ["c-next", None]
    assert isinstance(pages[-1].terminal, Done)
    assert canonical_query({"limit": "100", "after_cursor": "saved"}, drop=("after_cursor",)) == (
        "limit=100"
    )
