import asyncio
import json
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest

from pme.platform.clock import FakeClock
from pme.platform.pagination import (
    CursorStalled,
    Done,
    ExhaustedReason,
    NextQuery,
    Page,
    PaginationState,
    advance,
    canonical_query,
    page_fingerprint,
)
from pme.platform.retry import RetryPolicy
from pme.venues.kalshi.client import KalshiClient
from pme.venues.kalshi.limits import EVENTS, SERIES_LIST, Endpoint
from pme.venues.kalshi.pagination import (
    KalshiPage,
    PageRefused,
    walk_events,
    walk_markets,
    walk_series,
)

ENDPOINT = "/markets"
ARG = "limit=100&status=active"
FIXTURES = Path(__file__).parent / "fixtures"
BASE_URL = "https://api.elections.kalshi.com/trade-api/v2"
FAST_POLICY = RetryPolicy(max_attempts=2, base_delay_s=0.001, max_delay_s=0.001)

Handler = Callable[[httpx.Request], httpx.Response]


def make_state(pages: int = 0) -> PaginationState:
    return PaginationState(endpoint=ENDPOINT, canonical_query=ARG, pages=pages)


def make_page(ids: tuple[str, ...], cursor: str | None, next_cursor: str | None) -> Page:
    return Page(
        endpoint=ENDPOINT,
        canonical_query=ARG,
        cursor=cursor,
        next_cursor=next_cursor,
        ids=ids,
    )


def test_fingerprint_is_stable_and_64_hex_characters() -> None:
    first = page_fingerprint(ENDPOINT, ARG, "A", "C", 3)
    assert first == page_fingerprint(ENDPOINT, ARG, "A", "C", 3)
    assert len(first) == 64
    assert set(first) <= set("0123456789abcdef")


def test_fingerprint_changes_when_any_one_field_changes() -> None:
    base = page_fingerprint(ENDPOINT, ARG, "A", "C", 3)
    assert base != page_fingerprint("/markets/trades", ARG, "A", "C", 3)
    assert base != page_fingerprint(ENDPOINT, "limit=10&status=active", "A", "C", 3)
    assert base != page_fingerprint(ENDPOINT, ARG, "B", "C", 3)
    assert base != page_fingerprint(ENDPOINT, ARG, "A", "D", 3)
    assert base != page_fingerprint(ENDPOINT, ARG, "A", "C", 4)
    assert base != page_fingerprint(ENDPOINT, ARG, None, "C", 3)


def test_canonical_query_drops_the_cursor_and_ignores_insertion_order() -> None:
    assert canonical_query({"b": "2", "a": "1", "cursor": "x"}) == "a=1&b=2"
    assert canonical_query({"cursor": "y", "a": "1", "b": "2"}) == "a=1&b=2"


def test_canonical_query_keeps_values_it_cannot_re_encode() -> None:
    assert canonical_query({"tickers": "A,B", "limit": "100"}) == "limit=100&tickers=A,B"


def test_a_cursor_that_replays_page_one_stalls_after_one_next_query() -> None:
    state = make_state()
    page = make_page(("A", "B"), "c1", "c1")
    results: list[NextQuery | Done | CursorStalled] = []

    for _ in range(5):
        result = advance(state, page)
        results.append(result)
        if not isinstance(result, NextQuery):
            break
        state, page = result.state, make_page(("A", "B"), result.cursor, "c1")

    assert len([r for r in results if isinstance(r, NextQuery)]) == 1
    final = results[-1]
    assert isinstance(final, CursorStalled)
    assert final.reason == "repeated_page"


def test_a_cursor_replaying_different_ids_stalls_on_no_new_ids() -> None:
    first = make_page(("A", "B"), "c1", "c2")
    step = advance(make_state(), first)
    assert isinstance(step, NextQuery)

    replay = make_page(("B", "A"), "c1", "c2")
    result = advance(step.state, replay)
    assert isinstance(result, CursorStalled)
    assert result.reason == "no_new_ids"
    assert replay.fingerprint() != first.fingerprint()


def test_an_unpaged_fetch_reports_single_fetch_not_cursor_empty() -> None:
    page = Page(
        endpoint=ENDPOINT,
        canonical_query="event_ticker=EV1",
        cursor=None,
        next_cursor="ignored",
        ids=("A", "B"),
        exhausted_reason=ExhaustedReason.SINGLE_FETCH,
    )
    state = PaginationState(endpoint=ENDPOINT, canonical_query="event_ticker=EV1")
    result = advance(state, page)
    assert isinstance(result, Done)
    assert result.exhausted_reason is ExhaustedReason.SINGLE_FETCH


def test_a_two_page_walk_ends_on_cursor_empty_with_every_id_seen() -> None:
    first = advance(make_state(), make_page(("A", "B"), None, "c1"))
    assert isinstance(first, NextQuery)
    second = advance(first.state, make_page(("C",), "c1", None))
    assert isinstance(second, Done)
    assert second.exhausted_reason is ExhaustedReason.CURSOR_EMPTY
    assert second.state.pages == 2
    assert second.state.seen_ids == frozenset({"A", "B", "C"})


def test_a_page_with_an_empty_next_cursor_is_done() -> None:
    result = advance(make_state(), make_page(("A",), None, ""))
    assert isinstance(result, Done)
    assert result.exhausted_reason is ExhaustedReason.CURSOR_EMPTY


def test_an_unchanged_next_cursor_is_not_a_stall_while_ids_advance() -> None:
    first = advance(make_state(), make_page(("A", "B"), None, "c1"))
    assert isinstance(first, NextQuery)
    second = advance(first.state, make_page(("C", "D"), "c1", "c1"))
    assert isinstance(second, NextQuery)
    assert second.cursor == "c1"


def test_a_page_from_a_different_query_is_refused() -> None:
    page = Page(
        endpoint=ENDPOINT,
        canonical_query="limit=10&status=active",
        cursor="c1",
        next_cursor="c2",
        ids=("A",),
    )
    with pytest.raises(ValueError, match="does not match"):
        advance(make_state(), page)


def test_a_page_without_an_endpoint_or_query_is_refused() -> None:
    with pytest.raises(ValueError, match="endpoint"):
        Page(endpoint="", canonical_query=ARG, cursor=None, next_cursor=None, ids=())
    with pytest.raises(ValueError, match="canonical query"):
        Page(endpoint=ENDPOINT, canonical_query="", cursor=None, next_cursor=None, ids=())


class RecordingBudget:
    def __init__(self) -> None:
        self.charges: list[tuple[str, int]] = []

    async def acquire(self, endpoint: Endpoint, items: int = 1) -> None:
        self.charges.append((endpoint.name, items))


@dataclass
class Wire:
    result: list[KalshiPage]
    seen: list[httpx.Request]
    budget: RecordingBudget


def run_walk(
    handler: Handler,
    call: Callable[[KalshiClient], AsyncIterator[KalshiPage]],
) -> Wire:
    seen: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request)

    mock = httpx.AsyncClient(
        transport=httpx.MockTransport(record), base_url=BASE_URL, follow_redirects=False
    )
    budget = RecordingBudget()

    async def go() -> list[KalshiPage]:
        client = KalshiClient(BASE_URL, budget, FakeClock(), client=mock, policy=FAST_POLICY)
        try:
            return [page async for page in call(client)]
        finally:
            await mock.aclose()

    return Wire(result=asyncio.run(go()), seen=seen, budget=budget)


def fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


def json_page(body: dict[str, Any]) -> httpx.Response:
    return httpx.Response(200, json=body)


def test_a_two_page_markets_walk_records_cursors_ids_and_ends_cursor_empty() -> None:
    market = fixture("markets_limit_1.json")["markets"][0]
    first = {"markets": [market, {**market, "ticker": "KX-M2"}], "cursor": "c1"}
    second = {"markets": [{**market, "ticker": "KX-M3"}], "cursor": ""}
    stages = iter([first, second])

    wire = run_walk(lambda request: json_page(next(stages)), lambda client: walk_markets(client))
    pages = wire.result

    assert [request.url.path for request in wire.seen] == ["/trade-api/v2/markets"] * 2
    assert [request.url.params.get("cursor") for request in wire.seen] == [None, "c1"]
    assert all(request.url.params["limit"] == "100" for request in wire.seen)
    assert len(pages) == 2
    assert pages[0].terminal is None
    assert pages[0].cursor is None
    assert pages[0].next_cursor == "c1"
    assert pages[0].ids == (market["ticker"], "KX-M2")
    assert pages[0].items == (market, {**market, "ticker": "KX-M2"})
    assert pages[1].cursor == "c1"
    assert pages[1].next_cursor is None
    assert pages[1].ids == ("KX-M3",)
    assert isinstance(pages[1].terminal, Done)
    assert pages[1].terminal.exhausted_reason is ExhaustedReason.CURSOR_EMPTY
    assert wire.budget.charges == [("/markets", 1), ("/markets", 1)]


def test_a_damaged_markets_cursor_stalls_after_one_extra_request() -> None:
    body = {"markets": [{"ticker": "KX-1"}], "cursor": "c1"}

    wire = run_walk(lambda request: json_page(body), lambda client: walk_markets(client))

    assert [request.url.params.get("cursor") for request in wire.seen] == [None, "c1"]
    assert len(wire.result) == 2
    assert wire.result[0].terminal is None
    stalled = wire.result[-1].terminal
    assert isinstance(stalled, CursorStalled)
    assert stalled.reason == "no_new_ids"


def test_an_events_400_is_one_request_and_a_terminal_page_refused() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, json={"code": "bad_request", "message": "bad cursor"})

    wire = run_walk(handler, lambda client: walk_events(client))

    assert len(wire.seen) == 1
    assert wire.seen[0].url.path == "/trade-api/v2/events"
    assert len(wire.result) == 1
    page = wire.result[0]
    assert page.items == ()
    assert page.ids == ()
    refused = page.terminal
    assert isinstance(refused, PageRefused)
    assert refused.status == 400
    assert "400" in refused.reason


@pytest.mark.parametrize(
    "query",
    [{"event_ticker": "KX-1"}, {"tickers": ("KX-1",)}],
    ids=["event_ticker", "tickers"],
)
def test_a_single_fetch_query_ends_after_one_page(query: dict[str, Any]) -> None:
    body = {"markets": [{"ticker": "KX-1"}], "cursor": "unused"}

    wire = run_walk(
        lambda request: json_page(body),
        lambda client: walk_markets(client, query=query),
    )

    assert len(wire.seen) == 1
    assert len(wire.result) == 1
    page = wire.result[0]
    assert page.exhausted_reason is ExhaustedReason.SINGLE_FETCH
    assert isinstance(page.terminal, Done)
    assert page.terminal.exhausted_reason is ExhaustedReason.SINGLE_FETCH


def test_a_markets_walk_clamps_its_limit_through_the_endpoint() -> None:
    body = {"markets": [{"ticker": "KX-1"}], "cursor": ""}

    wire = run_walk(
        lambda request: json_page(body),
        lambda client: walk_markets(client, limit=5000),
    )

    assert wire.seen[0].url.params["limit"] == "1000"


def test_a_resumed_walk_sends_the_saved_cursor_and_drops_it_from_the_canonical_query() -> None:
    body = {"markets": [{"ticker": "KX-1"}], "cursor": ""}

    wire = run_walk(
        lambda request: json_page(body),
        lambda client: walk_markets(client, cursor="saved"),
    )

    page = wire.result[0]
    assert wire.seen[0].url.params.get("cursor") == "saved"
    assert page.cursor == "saved"
    assert isinstance(page.terminal, Done)
    assert canonical_query({"limit": "100", "cursor": "saved"}) == "limit=100"


def test_walk_series_uses_the_assumed_series_and_ticker_shape() -> None:
    first = {"series": [{"ticker": "SER-1"}, {"ticker": "SER-2"}], "cursor": "s1"}
    second = {"series": [{"ticker": "SER-3"}], "cursor": ""}
    stages = iter([first, second])

    wire = run_walk(lambda request: json_page(next(stages)), lambda client: walk_series(client))
    pages = wire.result

    assert [request.url.path for request in wire.seen] == ["/trade-api/v2/series"] * 2
    assert [request.url.params.get("cursor") for request in wire.seen] == [None, "s1"]
    assert all(request.url.params["limit"] == "100" for request in wire.seen)
    assert [page.ids for page in pages] == [("SER-1", "SER-2"), ("SER-3",)]
    assert [page.next_cursor for page in pages] == ["s1", None]
    assert pages[0].items == ({"ticker": "SER-1"}, {"ticker": "SER-2"})
    assert isinstance(pages[-1].terminal, Done)
    assert pages[-1].terminal.exhausted_reason is ExhaustedReason.CURSOR_EMPTY


def test_series_list_exists_with_the_events_caps() -> None:
    assert SERIES_LIST.name == "/series"
    assert SERIES_LIST.paginated is True
    assert SERIES_LIST.cost_tokens == 10
    assert SERIES_LIST.default_limit == EVENTS.default_limit == 100
    assert SERIES_LIST.max_limit == EVENTS.max_limit == 200
