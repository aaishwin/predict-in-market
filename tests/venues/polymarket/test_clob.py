import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest

from pme.contracts import BookView, Refusal
from pme.platform.clock import FakeClock
from pme.platform.retry import RetryPolicy
from pme.venues.polymarket.client import PolymarketClient
from pme.venues.polymarket.clob import (
    BookResult,
    BooksResult,
    PriceResult,
    get_book,
    get_books,
    get_price,
)
from pme.venues.polymarket.limits import CLOB_BOOKS, Endpoint

FIXTURES = Path(__file__).parent / "fixtures"
CLOB_URL = "https://clob.polymarket.com"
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
        transport=httpx.MockTransport(record), base_url=CLOB_URL, follow_redirects=False
    )
    budget = RecordingBudget()
    sleeps = Sleeps()
    clock = FakeClock(now=TS_RECV_S)

    async def go() -> Any:
        client = PolymarketClient(CLOB_URL, budget, clock, client=mock, policy=policy, sleep=sleeps)
        try:
            return await call(client, clock)
        finally:
            await mock.aclose()

    return Wire(result=asyncio.run(go()), seen=seen, budget=budget, sleeps=sleeps)


def never(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"a refused call must not reach the transport: {request.url}")


def test_get_book_parses_one_book_with_its_receive_instant() -> None:
    body = fixture("clob_book_200.json")
    wire = run(
        lambda request: httpx.Response(200, json=body),
        lambda client, clock: get_book(client, clock=clock, token_id=body["asset_id"]),
    )

    request = wire.seen[0]
    assert request.url.path == "/book"
    assert request.url.params["token_id"] == body["asset_id"]
    result = wire.result
    assert isinstance(result, BookResult)
    book = result.book
    assert isinstance(book, BookView)
    assert book.market_id == body["market"]
    assert book.best_bid == 490_000
    assert book.best_ask == 510_000
    assert book.seq_or_hash == body["hash"]
    assert book.ts_exchange_ms == int(body["timestamp"])
    assert book.age_ms is not None and book.age_ms >= 0


def test_a_425_with_retry_after_waits_and_is_tried_again() -> None:
    body = fixture("clob_book_200.json")
    answers = iter(
        [error_response("polymarket_425_retry_after.json"), httpx.Response(200, json=body)]
    )
    asked = float(fixture("polymarket_425_retry_after.json")["headers"]["retry-after"])

    wire = run(
        lambda request: next(answers),
        lambda client, clock: get_book(client, clock=clock, token_id=body["asset_id"]),
    )

    assert len(wire.seen) == 2
    assert wire.sleeps.delays == [asked]
    assert isinstance(wire.result.book, BookView)


def test_get_books_sends_the_ids_in_a_post_body_and_parses_per_token() -> None:
    body = fixture("clob_books_200.json")
    ids = [book["asset_id"] for book in body]

    wire = run(
        lambda request: httpx.Response(200, json=body),
        lambda client, clock: get_books(client, clock=clock, token_ids=ids),
    )

    request = wire.seen[0]
    assert request.method == "POST"
    assert request.url.path == "/books"
    assert json.loads(request.content) == [{"token_id": token_id} for token_id in ids]
    result = wire.result
    assert isinstance(result, BooksResult)
    assert not isinstance(result.books, Refusal)
    assert [token_id for token_id, _view in result.books] == ids
    assert wire.budget.charges == [("/books", 2)]


def test_more_ids_than_the_cap_is_refused_before_a_socket_opens() -> None:
    assert CLOB_BOOKS.max_ids is not None
    ids = ["1"] * (CLOB_BOOKS.max_ids + 1)

    with pytest.raises(ValueError, match="chunk it"):
        run(never, lambda client, clock: get_books(client, clock=clock, token_ids=ids))


def test_an_empty_batch_is_refused_locally() -> None:
    with pytest.raises(ValueError, match="at least one token id"):
        run(never, lambda client, clock: get_books(client, clock=clock, token_ids=[]))


def test_a_get_to_the_batch_route_is_the_venues_own_400_and_is_never_retried() -> None:

    async def call(client: PolymarketClient, clock: FakeClock) -> Any:
        return await client.request(CLOB_BOOKS, path="/books")

    wire = run(lambda request: error_response("clob_batch_get_400.json"), call)

    assert len(wire.seen) == 1
    assert wire.seen[0].method == "GET"
    assert wire.result.status == 400
    assert wire.sleeps.delays == []
    assert wire.budget.charges == [("/books", 1)]


def test_get_price_buy_is_the_best_bid() -> None:
    token_id = fixture("clob_book_200.json")["asset_id"]
    wire = run(
        lambda request: httpx.Response(200, json={"price": "0.49"}),
        lambda client, clock: get_price(client, token_id=token_id, side="BUY"),
    )

    params = wire.seen[0].url.params
    assert wire.seen[0].url.path == "/price"
    assert params["token_id"] == token_id
    assert params["side"] == "BUY"
    result = wire.result
    assert isinstance(result, PriceResult)
    assert result.price_micros == 490_000


@pytest.mark.parametrize("side", ["buy", "BUY ", "BID", ""])
def test_an_unknown_side_is_refused_before_a_request(side: str) -> None:
    with pytest.raises(ValueError, match="side"):
        run(never, lambda client, clock: get_price(client, token_id="123", side=side))


@pytest.mark.parametrize("token_id", ["", "0xabc", "12 3", "1&side=SELL", "../book"])
def test_a_token_id_that_is_not_decimal_digits_never_reaches_the_transport(token_id: str) -> None:
    with pytest.raises(ValueError, match="token id"):
        run(never, lambda client, clock: get_book(client, clock=clock, token_id=token_id))
