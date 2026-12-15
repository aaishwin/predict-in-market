import asyncio
import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest
from fakes import FailingWriter, FakeJournal, RecordingWriter

from pme.ingest.checkpoint import CheckpointState
from pme.ingest.poller import WalkResult
from pme.ingest.polymarket_rest import (
    BOOK_SWEEP,
    CHANNELS,
    DEFAULT_INTERVAL_S,
    MARKETS_WALK,
    parse_args,
    run_cycle,
)
from pme.platform.clock import FakeClock
from pme.platform.retry import RetryPolicy
from pme.venues.polymarket.client import PolymarketClient
from pme.venues.polymarket.limits import Endpoint

FIXTURES = Path(__file__).parent.parent / "venues" / "polymarket" / "fixtures"
GAMMA_URL = "https://gamma-api.polymarket.com"
CLOB_URL = "https://clob.polymarket.com"
TS_RECV_S = 1_765_791_600.123
TS_RECV_MS = int(TS_RECV_S * 1000)
FAST_POLICY = RetryPolicy(max_attempts=2, base_delay_s=0.001, max_delay_s=0.001)

BASE_MARKET: dict[str, Any] = json.loads((FIXTURES / "gamma_markets_keyset_200.json").read_text())[
    "markets"
][0]
EVENT: dict[str, Any] = json.loads((FIXTURES / "gamma_events_200.json").read_text())[0]
BOOKS_BYTES = (FIXTURES / "clob_books_200.json").read_bytes()

Handler = Callable[[httpx.Request], httpx.Response]
BooksHandler = Callable[[httpx.Request, int], httpx.Response]


def json_response(content: bytes) -> httpx.Response:
    return httpx.Response(200, content=content, headers={"content-type": "application/json"})


def market(index: int) -> dict[str, Any]:
    return {
        **BASE_MARKET,
        "id": str(100_000 + index),
        "clobTokenIds": json.dumps([str(1_000_000 + 2 * index), str(1_000_000 + 2 * index + 1)]),
    }


def tokens_for(count: int) -> list[str]:
    return [
        token
        for index in range(count)
        for token in (str(1_000_000 + 2 * index), str(1_000_000 + 2 * index + 1))
    ]


def markets_body(count: int = 2, *, next_cursor: str | None = None) -> bytes:
    body: dict[str, Any] = {"markets": [market(index) for index in range(count)]}
    if next_cursor is not None:
        body["next_cursor"] = next_cursor
    return json.dumps(body).encode("utf-8")


def events_body() -> bytes:
    return json.dumps({"events": [EVENT]}).encode("utf-8")


class RecordingBudget:
    def __init__(self) -> None:
        self.charges: list[tuple[str, int]] = []

    async def acquire(self, endpoint: Endpoint, items: int = 1) -> None:
        self.charges.append((endpoint.name, items))


ChannelWriter = RecordingWriter | FailingWriter


@dataclass
class Wire:
    results: tuple[WalkResult, ...]
    requests: list[httpx.Request]
    journal: FakeJournal
    writers: dict[str, ChannelWriter]
    budget: RecordingBudget


def run(
    handler: Handler,
    *,
    with_books: bool = False,
    journal: FakeJournal | None = None,
    should_stop: Callable[[], bool] | None = None,
    broken_channels: Sequence[str] = (),
) -> Wire:
    requests: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return handler(request)

    transport = httpx.MockTransport(record)
    gamma_mock = httpx.AsyncClient(transport=transport, base_url=GAMMA_URL, follow_redirects=False)
    clob_mock = httpx.AsyncClient(transport=transport, base_url=CLOB_URL, follow_redirects=False)
    budget = RecordingBudget()
    clock = FakeClock(now=TS_RECV_S)
    journal = journal if journal is not None else FakeJournal()
    writers: dict[str, ChannelWriter] = {
        channel: (FailingWriter() if channel in broken_channels else RecordingWriter())
        for channel in CHANNELS
    }

    async def go() -> tuple[WalkResult, ...]:
        gamma = PolymarketClient(GAMMA_URL, budget, clock, client=gamma_mock, policy=FAST_POLICY)
        clob = PolymarketClient(CLOB_URL, budget, clock, client=clob_mock, policy=FAST_POLICY)
        try:
            return await run_cycle(
                gamma=gamma,
                clob=clob,
                writers=writers,
                journal=journal,
                clock=clock,
                with_books=with_books,
                should_stop=should_stop,
            )
        finally:
            await gamma_mock.aclose()
            await clob_mock.aclose()

    return Wire(
        results=asyncio.run(go()),
        requests=requests,
        journal=journal,
        writers=writers,
        budget=budget,
    )


def handler_for(
    markets: bytes | Sequence[bytes] | None = None,
    *,
    events: bytes | None = None,
    books: BooksHandler | None = None,
) -> Handler:
    if markets is None:
        market_pages: list[bytes] = [markets_body()]
    elif isinstance(markets, bytes):
        market_pages = [markets]
    else:
        market_pages = list(markets)
    event_page = events if events is not None else events_body()
    book_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal book_calls
        path = request.url.path
        if request.url.host == "gamma-api.polymarket.com":
            if path == "/markets/keyset":
                if not market_pages:
                    raise AssertionError("more /markets/keyset requests than scripted pages")
                return json_response(market_pages.pop(0))
            if path == "/events/keyset":
                return json_response(event_page)
            raise AssertionError(f"unexpected gamma request: {request.url}")
        if request.url.host == "clob.polymarket.com":
            if path == "/books" and request.method == "POST":
                if books is None:
                    return json_response(BOOKS_BYTES)
                book_calls += 1
                return books(request, book_calls - 1)
            raise AssertionError(f"unexpected clob request: {request.method} {request.url}")
        raise AssertionError(f"unexpected host: {request.url}")

    return handler


def book_requests(wire: Wire) -> list[httpx.Request]:
    return [request for request in wire.requests if request.url.host == "clob.polymarket.com"]


def book_ids(request: httpx.Request) -> list[str]:
    body = json.loads(request.content)
    assert isinstance(body, list)
    return [entry["token_id"] for entry in body]


def finishes_by_name(wire: Wire) -> dict[str, dict[str, Any]]:
    return {finish["walk"].check_name: finish for finish in wire.journal.finishes}


def test_the_default_cycle_walks_markets_and_events_and_writes_no_books() -> None:
    markets = markets_body()
    wire = run(handler_for(markets))

    assert [(request.method, request.url.path) for request in wire.requests] == [
        ("GET", "/markets/keyset"),
        ("GET", "/events/keyset"),
    ]
    assert all(request.url.params["limit"] == "100" for request in wire.requests)
    assert all("after_cursor" not in request.url.params for request in wire.requests)
    assert book_requests(wire) == []

    frames = {channel: writer.frames for channel, writer in wire.writers.items()}
    assert len(frames["rest_markets"]) == 1
    assert frames["rest_markets"][0].market_id == "polymarket:/markets"
    assert frames["rest_markets"][0].payload == markets
    assert frames["rest_markets"][0].ts_recv_ms == TS_RECV_MS
    assert frames["rest_events"][0].market_id == "polymarket:/events"
    assert frames["rest_events"][0].payload == events_body()
    assert frames["rest_books"] == []

    finishes = finishes_by_name(wire)
    assert set(finishes) == {"polymarket.rest_markets", "polymarket.rest_events"}
    assert finishes["polymarket.rest_markets"]["items_seen"] == 2
    assert finishes["polymarket.rest_markets"]["walk"].endpoint == "/markets/keyset"
    assert finishes["polymarket.rest_events"]["walk"].endpoint == "/events/keyset"
    for finish in finishes.values():
        assert finish["status"] == "OK"
        assert finish["checkpoint"] == "complete"
        assert finish["write_baseline"] is True
        assert finish["walk"].partition_key == "limit=100"
    assert wire.journal.saves == []


def test_1200_token_ids_send_three_post_books_requests_and_no_get_book() -> None:
    tokens = tokens_for(600)
    assert len(tokens) == 1200
    wire = run(handler_for(markets_body(600)), with_books=True)

    posts = book_requests(wire)
    assert len(posts) == 3
    assert all(request.method == "POST" and request.url.path == "/books" for request in posts)
    assert [len(book_ids(request)) for request in posts] == [500, 500, 200]
    assert [token for request in posts for token in book_ids(request)] == tokens
    assert not [
        request
        for request in wire.requests
        if request.url.host == "clob.polymarket.com" and request.url.path == "/book"
    ]

    book_frames = wire.writers["rest_books"].frames
    assert len(book_frames) == 3
    assert all(frame.market_id == "polymarket:/books" for frame in book_frames)
    assert all(frame.payload == BOOKS_BYTES for frame in book_frames)

    book_charges = [items for name, items in wire.budget.charges if name == "/books"]
    assert book_charges == [500, 500, 200]

    finish = wire.journal.finishes[-1]
    assert finish["walk"].check_name == "polymarket.rest_books"
    assert finish["walk"].partition_key == "current"
    assert finish["status"] == "OK"
    assert finish["items_seen"] == 1200
    assert finish["write_baseline"] is True
    assert finish["checkpoint"] == "keep"
    assert wire.results[-1].complete is True


def test_a_failed_books_batch_degrades_the_sweep_without_a_get_fallback() -> None:
    def books(request: httpx.Request, index: int) -> httpx.Response:
        if index == 0:
            return json_response(BOOKS_BYTES)
        return httpx.Response(400, json={"error": "bad token id"})

    wire = run(handler_for(markets_body(600), books=books), with_books=True)

    posts = book_requests(wire)
    assert len(posts) == 2
    assert all(request.method == "POST" and request.url.path == "/books" for request in posts)
    assert not [
        request
        for request in wire.requests
        if request.url.host == "clob.polymarket.com" and request.url.path == "/book"
    ]
    assert len(wire.writers["rest_books"].frames) == 1

    books_result = wire.results[-1]
    assert books_result.status == "DEGRADED"
    assert books_result.complete is False
    assert books_result.degraded_reason == "http_400"
    finish = wire.journal.finishes[-1]
    assert finish["walk"].check_name == "polymarket.rest_books"
    assert finish["status"] == "DEGRADED"
    assert finish["degraded_reason"] == "http_400"
    assert finish["items_seen"] == 500
    assert finish["write_baseline"] is False
    assert finish["checkpoint"] == "keep"


def test_a_failed_bronze_write_degrades_the_book_sweep_without_a_baseline() -> None:
    wire = run(
        handler_for(markets_body(600)),
        with_books=True,
        broken_channels=("rest_books",),
    )

    posts = book_requests(wire)
    assert len(posts) == 1
    assert posts[0].method == "POST"
    assert not [
        request
        for request in wire.requests
        if request.url.host == "clob.polymarket.com" and request.url.path == "/book"
    ]
    assert len(wire.writers["rest_books"].frames) == 1

    books_result = wire.results[-1]
    assert books_result.status == "DEGRADED"
    assert books_result.degraded_reason == "bronze_write_failed"
    assert books_result.complete is False
    assert books_result.items_seen == 0
    finish = wire.journal.finishes[-1]
    assert finish["walk"].check_name == "polymarket.rest_books"
    assert finish["status"] == "DEGRADED"
    assert finish["degraded_reason"] == "bronze_write_failed"
    assert finish["items_seen"] == 0
    assert finish["write_baseline"] is False
    assert finish["checkpoint"] == "keep"


def test_a_failed_bronze_write_on_a_discovery_walk_keeps_the_checkpoint() -> None:
    wire = run(handler_for(markets_body()), broken_channels=("rest_markets",))

    markets = wire.results[0]
    assert markets.status == "DEGRADED"
    assert markets.degraded_reason == "bronze_write_failed"
    assert markets.complete is False
    assert markets.items_seen == 0
    assert wire.journal.saves == []
    assert wire.journal.state(MARKETS_WALK) is None
    finishes = finishes_by_name(wire)
    assert finishes["polymarket.rest_markets"]["checkpoint"] == "keep"
    assert finishes["polymarket.rest_markets"]["write_baseline"] is False
    assert finishes["polymarket.rest_events"]["status"] == "OK"
    assert wire.writers["rest_markets"].frames


def test_a_resumed_gamma_walk_sends_the_saved_after_cursor_and_skips_the_baseline() -> None:
    journal = FakeJournal()
    journal.states[(MARKETS_WALK.venue, MARKETS_WALK.endpoint, MARKETS_WALK.canonical_query)] = (
        CheckpointState(cursor="saved", last_fingerprint=None, pages=1, completed_at_ms=None)
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "gamma-api.polymarket.com" and request.url.path == "/markets/keyset":
            cursor = request.url.params.get("after_cursor")
            if cursor != "saved":
                raise AssertionError(f"unexpected after_cursor {cursor!r}")
            return json_response(markets_body(1))
        return handler_for()(request)

    wire = run(handler, journal=journal)

    market_requests = [
        request for request in wire.requests if request.url.path == "/markets/keyset"
    ]
    assert len(market_requests) == 1
    assert market_requests[0].url.params["after_cursor"] == "saved"
    assert market_requests[0].url.params["limit"] == "100"
    assert "cursor" not in market_requests[0].url.params
    markets = finishes_by_name(wire)["polymarket.rest_markets"]
    assert markets["status"] == "OK"
    assert markets["checkpoint"] == "complete"
    assert markets["write_baseline"] is False
    assert wire.results[0].complete is True


def test_a_resumed_complete_markets_walk_skips_the_book_sweep() -> None:
    journal = FakeJournal()
    journal.states[(MARKETS_WALK.venue, MARKETS_WALK.endpoint, MARKETS_WALK.canonical_query)] = (
        CheckpointState(cursor="saved", last_fingerprint=None, pages=1, completed_at_ms=None)
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "gamma-api.polymarket.com" and request.url.path == "/markets/keyset":
            cursor = request.url.params.get("after_cursor")
            if cursor != "saved":
                raise AssertionError(f"unexpected after_cursor {cursor!r}")
            return json_response(markets_body(1))
        return handler_for()(request)

    wire = run(handler, with_books=True, journal=journal)

    markets = wire.results[0]
    assert markets.check_name == "polymarket.rest_markets"
    assert markets.complete is True
    assert markets.resumed is True
    assert [result.check_name for result in wire.results] == [
        "polymarket.rest_markets",
        "polymarket.rest_events",
    ]
    assert book_requests(wire) == [], "a resumed catalogue sweep spent book requests"
    assert wire.writers["rest_books"].frames == []
    assert "polymarket.rest_books" not in finishes_by_name(wire)

    fresh = run(handler_for(markets_body(1)), with_books=True)
    assert fresh.results[0].resumed is False
    assert len(book_requests(fresh)) == 1, "a fresh complete walk must still sweep the books"


def test_a_stalled_gamma_markets_walk_degrades_and_skips_the_book_sweep() -> None:
    page = markets_body(1, next_cursor="c1")
    wire = run(handler_for([page, page]), with_books=True)

    market_requests = [
        request for request in wire.requests if request.url.path == "/markets/keyset"
    ]
    assert [request.url.params.get("after_cursor") for request in market_requests] == [None, "c1"]
    assert book_requests(wire) == []
    assert wire.writers["rest_books"].frames == []
    assert len(wire.writers["rest_markets"].frames) == 1

    finishes = finishes_by_name(wire)
    markets = finishes["polymarket.rest_markets"]
    assert markets["status"] == "DEGRADED"
    assert markets["degraded_reason"] == "duplicate_page_ids"
    assert markets["checkpoint"] == "reset"
    assert markets["write_baseline"] is False
    assert finishes["polymarket.rest_events"]["status"] == "OK"
    assert wire.results[0].complete is False


def test_a_stop_after_a_committed_markets_page_ends_the_cycle_before_events() -> None:
    first = markets_body(1, next_cursor="c1")
    second = markets_body(1)
    wire = run(handler_for([first, second]), should_stop=lambda: True)

    assert [(request.url.path) for request in wire.requests] == ["/markets/keyset"]
    assert len(wire.results) == 1
    assert wire.results[0].status == "STOPPED"
    assert wire.results[0].complete is False
    finish = wire.journal.finishes[0]
    assert finish["status"] == "STOPPED"
    assert finish["checkpoint"] == "keep"
    assert finish["write_baseline"] is False
    state = wire.journal.state(MARKETS_WALK)
    assert state is not None
    assert state.completed_at_ms is None
    assert state.cursor == "c1"
    assert state.pages == 1
    assert BOOK_SWEEP.check_name == "polymarket.rest_books"


def test_cli_defaults_are_once_off_interval_900_and_no_books() -> None:
    args = parse_args([])

    assert args.once is False
    assert args.interval_s == DEFAULT_INTERVAL_S == 900.0
    assert args.with_books is False


def test_cli_accepts_once_interval_and_with_books() -> None:
    args = parse_args(["--once", "--interval-s", "30", "--with-books"])

    assert args.once is True
    assert args.interval_s == 30.0
    assert args.with_books is True


@pytest.mark.parametrize("value", ["0", "-5", "abc", "inf", "nan"])
def test_cli_refuses_an_interval_that_is_not_positive_seconds(value: str) -> None:
    with pytest.raises(SystemExit) as exit_info:
        parse_args(["--interval-s", value])

    assert exit_info.value.code == 2


def test_cli_help_exits_zero_without_reading_settings() -> None:
    with pytest.raises(SystemExit) as exit_info:
        parse_args(["--help"])

    assert exit_info.value.code == 0
