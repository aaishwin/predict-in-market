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
from pme.ingest.kalshi_rest import (
    CHANNELS,
    DEFAULT_INTERVAL_S,
    MARKETS_WALK,
    orderbook_chunk_size,
    parse_args,
    run_cycle,
)
from pme.ingest.poller import WalkResult
from pme.platform.clock import FakeClock
from pme.platform.retry import RetryPolicy
from pme.venues.kalshi.client import KalshiClient
from pme.venues.kalshi.limits import Endpoint, InProcessBudget

FIXTURES = Path(__file__).parent / "fixtures"
VENUE_FIXTURES = Path(__file__).parent.parent / "venues" / "kalshi" / "fixtures"
BASE_URL = "https://api.elections.kalshi.com/trade-api/v2"
TS_RECV_S = 1_765_791_600.123
TS_RECV_MS = int(TS_RECV_S * 1000)
FAST_POLICY = RetryPolicy(max_attempts=2, base_delay_s=0.001, max_delay_s=0.001)

Handler = Callable[[httpx.Request], httpx.Response]
OrderbookHandler = Callable[[httpx.Request, int], httpx.Response]


def fixture_bytes(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def json_response(content: bytes) -> httpx.Response:
    return httpx.Response(200, content=content, headers={"content-type": "application/json"})


def markets_page(tickers: Sequence[str], cursor: str = "") -> bytes:
    body = {"markets": [{"ticker": ticker} for ticker in tickers], "cursor": cursor}
    return json.dumps(body).encode("utf-8")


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
    capacity_tokens_per_s: float = 1000,
    journal: FakeJournal | None = None,
    should_stop: Callable[[], bool] | None = None,
    broken_channels: Sequence[str] = (),
) -> Wire:
    requests: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return handler(request)

    mock = httpx.AsyncClient(
        transport=httpx.MockTransport(record), base_url=BASE_URL, follow_redirects=False
    )
    budget = RecordingBudget()
    clock = FakeClock(now=TS_RECV_S)
    journal = journal if journal is not None else FakeJournal()
    writers: dict[str, ChannelWriter] = {
        channel: (FailingWriter() if channel in broken_channels else RecordingWriter())
        for channel in CHANNELS
    }

    async def go() -> tuple[WalkResult, ...]:
        client = KalshiClient(BASE_URL, budget, clock, client=mock, policy=FAST_POLICY)
        try:
            return await run_cycle(
                client=client,
                writers=writers,
                journal=journal,
                clock=clock,
                capacity_tokens_per_s=capacity_tokens_per_s,
                with_books=with_books,
                should_stop=should_stop,
            )
        finally:
            await mock.aclose()

    return Wire(
        results=asyncio.run(go()),
        requests=requests,
        journal=journal,
        writers=writers,
        budget=budget,
    )


def handler_for(
    markets: bytes | Sequence[bytes],
    *,
    orderbooks: OrderbookHandler | None = None,
) -> Handler:
    market_pages: list[bytes] = [markets] if isinstance(markets, bytes) else list(markets)
    events_page = fixture_bytes("kalshi_events_page_200.json")
    series_page = fixture_bytes("kalshi_series_page_200.json")
    book_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal book_calls
        path = request.url.path
        if path == "/trade-api/v2/markets":
            if not market_pages:
                raise AssertionError("more /markets requests than scripted pages")
            return json_response(market_pages.pop(0))
        if path == "/trade-api/v2/events":
            return json_response(events_page)
        if path == "/trade-api/v2/series":
            return json_response(series_page)
        if path == "/trade-api/v2/markets/orderbooks":
            if orderbooks is None:
                return json_response(b'{"orderbooks": []}')
            book_calls += 1
            return orderbooks(request, book_calls - 1)
        raise AssertionError(f"unexpected request: {request.url}")

    return handler


def book_requests(wire: Wire) -> list[httpx.Request]:
    return [
        request
        for request in wire.requests
        if request.url.path == "/trade-api/v2/markets/orderbooks"
    ]


def chunk_sizes(requests: Sequence[httpx.Request]) -> list[int]:
    return [len(request.url.params.get_list("tickers")) for request in requests]


def finishes_by_name(wire: Wire) -> dict[str, dict[str, Any]]:
    return {finish["walk"].check_name: finish for finish in wire.journal.finishes}


def test_orderbook_chunk_size_follows_the_lane_bucket() -> None:
    assert orderbook_chunk_size(32) == 3
    assert orderbook_chunk_size(1000) == 100
    assert orderbook_chunk_size(30) == 3
    assert orderbook_chunk_size(29) == 2
    assert orderbook_chunk_size(9) == 1
    assert orderbook_chunk_size(5000) == 100


def test_the_default_rest_lane_derates_to_32_tokens_and_chunks_of_three() -> None:
    capacity = InProcessBudget.for_lane(40, FakeClock()).capacity_tokens_per_s

    assert capacity == 32
    assert orderbook_chunk_size(capacity) == 3


def test_a_discovery_cycle_writes_one_frame_per_channel_and_records_each_walk() -> None:
    markets = fixture_bytes("kalshi_markets_page_200.json")
    wire = run(handler_for(markets))

    assert [request.url.path for request in wire.requests] == [
        "/trade-api/v2/markets",
        "/trade-api/v2/events",
        "/trade-api/v2/series",
    ]
    assert [request.url.params["limit"] for request in wire.requests] == ["100", "100", "100"]
    assert [result.check_name for result in wire.results] == [
        "kalshi.rest_markets",
        "kalshi.rest_events",
        "kalshi.rest_series",
    ]
    assert all(result.complete for result in wire.results)

    frames = {channel: writer.frames for channel, writer in wire.writers.items()}
    assert len(frames["rest_markets"]) == 1
    assert frames["rest_markets"][0].market_id == "kalshi:/markets"
    assert frames["rest_markets"][0].payload == markets
    assert frames["rest_markets"][0].ts_recv_ms == TS_RECV_MS
    assert frames["rest_events"][0].market_id == "kalshi:/events"
    assert frames["rest_events"][0].payload == fixture_bytes("kalshi_events_page_200.json")
    assert frames["rest_series"][0].market_id == "kalshi:/series"
    assert frames["rest_series"][0].payload == fixture_bytes("kalshi_series_page_200.json")
    assert frames["rest_orderbooks"] == []

    finishes = finishes_by_name(wire)
    assert set(finishes) == {
        "kalshi.rest_markets",
        "kalshi.rest_events",
        "kalshi.rest_series",
    }
    assert finishes["kalshi.rest_markets"]["items_seen"] == 3
    assert finishes["kalshi.rest_events"]["items_seen"] == 2
    assert finishes["kalshi.rest_series"]["items_seen"] == 1
    for finish in finishes.values():
        assert finish["status"] == "OK"
        assert finish["checkpoint"] == "complete"
        assert finish["write_baseline"] is True
        assert finish["walk"].partition_key == "limit=100"


def test_250_tickers_on_a_budget_admitting_100_send_three_orderbook_batches() -> None:
    tickers = [f"KX-{index:03d}" for index in range(250)]
    book_page = (VENUE_FIXTURES / "orderbooks_batch.json").read_bytes()
    wire = run(
        handler_for(
            markets_page(tickers),
            orderbooks=lambda request, index: json_response(book_page),
        ),
        with_books=True,
        capacity_tokens_per_s=1000,
    )

    books = book_requests(wire)
    assert chunk_sizes(books) == [100, 100, 50]
    sent = [request.url.params.get_list("tickers") for request in books]
    assert sent == [tickers[:100], tickers[100:200], tickers[200:]]
    assert all(request.url.params["depth"] == "100" for request in books)
    assert not [request for request in wire.requests if request.url.path.endswith("/orderbook")]

    book_frames = wire.writers["rest_orderbooks"].frames
    assert len(book_frames) == 3
    assert all(frame.market_id == "kalshi:/markets/orderbooks" for frame in book_frames)
    assert all(frame.payload == book_page for frame in book_frames)
    assert all(frame.ts_recv_ms == TS_RECV_MS for frame in book_frames)

    book_charges = [items for name, items in wire.budget.charges if name == "/markets/orderbooks"]
    assert book_charges == [100, 100, 50]

    finish = wire.journal.finishes[-1]
    assert finish["walk"].check_name == "kalshi.rest_orderbooks"
    assert finish["walk"].partition_key == "current"
    assert finish["status"] == "OK"
    assert finish["items_seen"] == 250
    assert finish["write_baseline"] is True
    assert finish["checkpoint"] == "keep"
    assert wire.results[-1].complete is True


def test_250_tickers_on_the_default_lane_send_chunks_of_three() -> None:
    capacity = InProcessBudget.for_lane(40, FakeClock()).capacity_tokens_per_s
    tickers = [f"KX-{index:03d}" for index in range(250)]
    book_page = (VENUE_FIXTURES / "orderbooks_batch.json").read_bytes()
    wire = run(
        handler_for(
            markets_page(tickers),
            orderbooks=lambda request, index: json_response(book_page),
        ),
        with_books=True,
        capacity_tokens_per_s=capacity,
    )

    books = book_requests(wire)
    assert chunk_sizes(books) == [3] * 83 + [1]
    assert [
        ticker for request in books for ticker in request.url.params.get_list("tickers")
    ] == tickers
    assert len(wire.writers["rest_orderbooks"].frames) == 84


def test_a_failed_orderbook_batch_degrades_the_sweep_without_a_per_market_get() -> None:
    tickers = [f"KX-{index:03d}" for index in range(250)]
    book_page = (VENUE_FIXTURES / "orderbooks_batch.json").read_bytes()

    def orderbooks(request: httpx.Request, index: int) -> httpx.Response:
        if index == 0:
            return json_response(book_page)
        return httpx.Response(400, json={"code": "bad_request", "message": "unknown ticker"})

    wire = run(
        handler_for(markets_page(tickers), orderbooks=orderbooks),
        with_books=True,
        capacity_tokens_per_s=1000,
    )

    assert len(book_requests(wire)) == 2
    assert not [request for request in wire.requests if request.url.path.endswith("/orderbook")]
    assert len(wire.writers["rest_orderbooks"].frames) == 1

    books = wire.results[-1]
    assert books.status == "DEGRADED"
    assert books.complete is False
    assert books.degraded_reason == "http_400"
    finish = wire.journal.finishes[-1]
    assert finish["status"] == "DEGRADED"
    assert finish["degraded_reason"] == "http_400"
    assert finish["items_seen"] == 100
    assert finish["write_baseline"] is False
    assert finish["checkpoint"] == "keep"


def test_a_failed_bronze_write_degrades_the_book_sweep_without_a_baseline() -> None:
    tickers = [f"KX-{index:03d}" for index in range(250)]
    book_page = (VENUE_FIXTURES / "orderbooks_batch.json").read_bytes()
    wire = run(
        handler_for(
            markets_page(tickers),
            orderbooks=lambda request, index: json_response(book_page),
        ),
        with_books=True,
        capacity_tokens_per_s=1000,
        broken_channels=("rest_orderbooks",),
    )

    assert len(book_requests(wire)) == 1
    assert len(wire.writers["rest_orderbooks"].frames) == 1
    books = wire.results[-1]
    assert books.status == "DEGRADED"
    assert books.degraded_reason == "bronze_write_failed"
    assert books.complete is False
    assert books.items_seen == 0
    finish = wire.journal.finishes[-1]
    assert finish["walk"].check_name == "kalshi.rest_orderbooks"
    assert finish["status"] == "DEGRADED"
    assert finish["degraded_reason"] == "bronze_write_failed"
    assert finish["items_seen"] == 0
    assert finish["write_baseline"] is False
    assert finish["checkpoint"] == "keep"


def test_a_failed_bronze_write_on_a_discovery_walk_keeps_the_checkpoint() -> None:
    wire = run(
        handler_for(fixture_bytes("kalshi_markets_page_200.json")),
        broken_channels=("rest_markets",),
    )

    markets = wire.results[0]
    assert markets.status == "DEGRADED"
    assert markets.degraded_reason == "bronze_write_failed"
    assert markets.complete is False
    assert markets.items_seen == 0
    assert wire.journal.saves == []
    assert wire.journal.state(MARKETS_WALK) is None
    finishes = finishes_by_name(wire)
    assert finishes["kalshi.rest_markets"]["checkpoint"] == "keep"
    assert finishes["kalshi.rest_markets"]["write_baseline"] is False
    assert finishes["kalshi.rest_events"]["status"] == "OK"
    assert wire.writers["rest_markets"].frames


def test_a_resumed_markets_walk_skips_the_orderbook_sweep() -> None:
    journal = FakeJournal()
    journal.states[(MARKETS_WALK.venue, MARKETS_WALK.endpoint, MARKETS_WALK.canonical_query)] = (
        CheckpointState(cursor="saved", last_fingerprint=None, pages=1, completed_at_ms=None)
    )
    base = handler_for(
        markets_page(["KX-1"]),
        orderbooks=lambda request, index: json_response(b'{"orderbooks": []}'),
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/trade-api/v2/markets":
            cursor = request.url.params.get("cursor")
            if cursor != "saved":
                raise AssertionError(f"unexpected cursor {cursor!r}")
            return json_response(markets_page(["KX-1"]))
        return base(request)

    wire = run(handler, with_books=True, journal=journal)

    markets = wire.results[0]
    assert markets.check_name == "kalshi.rest_markets"
    assert markets.complete is True
    assert markets.resumed is True
    assert [result.check_name for result in wire.results] == [
        "kalshi.rest_markets",
        "kalshi.rest_events",
        "kalshi.rest_series",
    ]
    assert book_requests(wire) == [], "a resumed catalogue sweep spent orderbook requests"
    assert wire.writers["rest_orderbooks"].frames == []
    assert "kalshi.rest_orderbooks" not in finishes_by_name(wire)

    fresh = run(
        handler_for(
            markets_page(["KX-1"]),
            orderbooks=lambda request, index: json_response(b'{"orderbooks": []}'),
        ),
        with_books=True,
        capacity_tokens_per_s=1000,
    )
    assert fresh.results[0].resumed is False
    assert len(book_requests(fresh)) == 1, "a fresh complete walk must still sweep the orderbooks"


def test_a_stalled_markets_walk_still_walks_events_and_series_but_skips_the_books() -> None:
    page = markets_page(["KX-1"], cursor="c1")
    wire = run(handler_for([page, page]), with_books=True)

    market_requests = [
        request for request in wire.requests if request.url.path == "/trade-api/v2/markets"
    ]
    assert [request.url.params.get("cursor") for request in market_requests] == [None, "c1"]
    assert book_requests(wire) == []
    assert wire.writers["rest_orderbooks"].frames == []
    assert len(wire.writers["rest_markets"].frames) == 1

    finishes = finishes_by_name(wire)
    markets = finishes["kalshi.rest_markets"]
    assert markets["status"] == "DEGRADED"
    assert markets["degraded_reason"] == "duplicate_page_ids"
    assert markets["checkpoint"] == "reset"
    assert markets["write_baseline"] is False
    assert finishes["kalshi.rest_events"]["status"] == "OK"
    assert finishes["kalshi.rest_series"]["status"] == "OK"
    assert wire.results[0].complete is False


def test_a_refused_markets_page_degrades_with_its_http_status_and_writes_no_frame() -> None:
    base = handler_for(markets_page(["KX-1"]))

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/trade-api/v2/markets":
            return httpx.Response(400, json={"code": "bad_request", "message": "bad cursor"})
        return base(request)

    wire = run(handler)

    assert len([r for r in wire.requests if r.url.path == "/trade-api/v2/markets"]) == 1
    assert wire.writers["rest_markets"].frames == []
    markets = finishes_by_name(wire)["kalshi.rest_markets"]
    assert markets["status"] == "DEGRADED"
    assert markets["degraded_reason"] == "http_400"
    assert markets["checkpoint"] == "reset"
    assert markets["write_baseline"] is False
    assert [result.check_name for result in wire.results] == [
        "kalshi.rest_markets",
        "kalshi.rest_events",
        "kalshi.rest_series",
    ]


def test_a_stop_after_a_committed_page_ends_the_cycle_before_the_other_walks() -> None:
    first = markets_page(["KX-1"], cursor="c1")
    second = markets_page(["KX-2"])
    wire = run(handler_for([first, second]), should_stop=lambda: True)

    assert [request.url.path for request in wire.requests] == ["/trade-api/v2/markets"]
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
