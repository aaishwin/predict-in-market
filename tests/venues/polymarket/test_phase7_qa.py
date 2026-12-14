import asyncio
import json
import math
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import pme.venues.polymarket.parse as polymarket_parse
from pme.contracts.book import BookView
from pme.contracts.market import MarketVersion
from pme.contracts.quantity import Refusal
from pme.contracts.records import Resolution
from pme.platform.clock import FakeClock
from pme.platform.pagination import CursorStalled, Done
from pme.platform.retry import RetryPolicy
from pme.venues.polymarket.client import PolymarketClient, VenueResponse
from pme.venues.polymarket.clob import get_books
from pme.venues.polymarket.gamma import PageRefused, list_markets, list_markets_keyset
from pme.venues.polymarket.limits import (
    CLOB_BOOK,
    CLOB_BOOKS,
    GAMMA_MARKETS,
    Endpoint,
    InProcessBudget,
)
from pme.venues.polymarket.parse import (
    EventMarket,
    PolymarketEvent,
    Tradability,
    TradabilityReport,
    next_cursor,
    page_items,
    parse_book,
    parse_books,
    parse_event,
    parse_event_market,
    parse_market,
    parse_price_history,
    parse_resolution,
    parse_tokens,
    proposed_price_micros,
    read_tradability,
)

FIXTURES = Path(__file__).parent / "fixtures"
GAMMA_BASE = "https://gamma-api.polymarket.com"
CLOB_BASE = "https://clob.polymarket.com"
TS = 1_766_000_000_000
CLOB_BATCH_CAP = 500

FAST = RetryPolicy(max_attempts=2, base_delay_s=0.001, max_delay_s=0.001)
JITTER = RetryPolicy(max_attempts=2, base_delay_s=0.5, max_delay_s=30.0)

Handler = Callable[[httpx.Request], httpx.Response]
Stage = tuple[int, dict[str, str], object]


def fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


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
    client: PolymarketClient
    requests: list[httpx.Request] = field(default_factory=list)
    sleeps: Sleeps = field(default_factory=Sleeps)
    budget: Any = None

    @property
    def attempts(self) -> int:
        return len(self.requests)


@contextmanager
def wired(
    handler: Handler,
    *,
    budget: Any = None,
    policy: RetryPolicy = FAST,
    base_url: str = GAMMA_BASE,
) -> Iterator[Wire]:
    requests: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return handler(request)

    mock = httpx.AsyncClient(
        transport=httpx.MockTransport(record), base_url=base_url, follow_redirects=False
    )
    charges = budget if budget is not None else RecordingBudget()
    sleeps = Sleeps()
    client = PolymarketClient(
        base_url, charges, FakeClock(), client=mock, policy=policy, sleep=sleeps
    )
    try:
        yield Wire(client=client, requests=requests, sleeps=sleeps, budget=charges)
    finally:
        asyncio.run(mock.aclose())


def error_handler(name: str) -> Handler:
    captured = fixture(name)
    body = json.dumps(captured["body"]).encode()

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(captured["http_status"], headers=captured["headers"], content=body)

    return handler


def json_handler(payload: object, status: int = 200) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json=payload)

    return handler


def sequence_handler(stages: list[Stage]) -> Handler:
    remaining = iter(stages)

    def handler(request: httpx.Request) -> httpx.Response:
        status, headers, body = next(remaining)
        return httpx.Response(status, headers=headers, json=body)

    return handler


def walk(iterator: Any) -> list[Any]:

    async def drain() -> list[Any]:
        return [page async for page in iterator]

    return asyncio.run(drain())


def market(ident: str, **overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = json.loads(
        json.dumps(fixture("gamma_markets_keyset_200.json")["markets"][0])
    )
    payload["id"] = ident
    payload.update(overrides)
    return payload


def assert_single_attempt(
    handler: Handler,
    endpoint: Endpoint,
    path: str,
    status: int,
    *,
    base_url: str = GAMMA_BASE,
    **kwargs: Any,
) -> Wire:
    with wired(handler, base_url=base_url) as wire:
        result = asyncio.run(wire.client.request(endpoint, path=path, **kwargs))

    assert isinstance(result, VenueResponse)
    assert result.status == status, f"{status} must reach the caller, got {result.status}"
    assert wire.attempts == 1, f"{status} retried {wire.attempts} times; the plan says one attempt"
    assert wire.sleeps.delays == [], f"{status} waited {wire.sleeps.delays} before retrying"
    return wire


def test_a_410_is_a_single_attempt_and_never_retried() -> None:
    assert_single_attempt(
        error_handler("clob_prices_history_410.json"),
        CLOB_BOOK,
        "/prices-history",
        410,
        base_url=CLOB_BASE,
        query=(("market", "1"),),
    )


def test_a_422_is_a_single_attempt_and_never_retried() -> None:
    assert_single_attempt(
        error_handler("gamma_offset_422.json"),
        GAMMA_MARKETS,
        "/markets",
        422,
        query=(("offset", "2001"),),
    )


def test_a_400_on_a_batch_post_is_a_single_attempt() -> None:
    assert_single_attempt(
        error_handler("clob_batch_get_400.json"),
        CLOB_BOOKS,
        "/books",
        400,
        base_url=CLOB_BASE,
        body=[{"id": "1"}],
    )


def test_a_405_on_a_batch_post_is_a_single_attempt() -> None:
    assert_single_attempt(
        json_handler({"error": "method not allowed"}, status=405),
        CLOB_BOOKS,
        "/books",
        405,
        base_url=CLOB_BASE,
        body=[{"id": "1"}],
    )


def test_a_get_to_books_returns_400_and_is_never_retried() -> None:
    wire = assert_single_attempt(
        error_handler("clob_batch_get_400.json"), CLOB_BOOKS, "/books", 400, base_url=CLOB_BASE
    )

    assert [request.method for request in wire.requests] == ["GET"], (
        "a bodyless call must be a GET, so the case is the one the venue answers 400"
    )


def test_a_non_retryable_data_envelope_is_one_attempt() -> None:
    envelope = {"error": "bad parameter", "code": "bad_parameter", "retryable": False}
    assert_single_attempt(
        json_handler(envelope, status=400),
        CLOB_BOOK,
        "/book",
        400,
        base_url=CLOB_BASE,
        query=(("token_id", "1"),),
    )


@pytest.mark.parametrize("cursor", ["absent", ""], ids=["absent-key", "empty-string"])
def test_an_absent_or_empty_next_cursor_ends_the_walk(cursor: str) -> None:
    page = dict(fixture("gamma_markets_keyset_terminal_200.json"))
    if cursor == "absent":
        assert "next_cursor" not in page, "the fixture must omit the key, not send an empty one"
    else:
        page["next_cursor"] = cursor

    with wired(json_handler(page)) as wire:
        pages = walk(list_markets_keyset(wire.client, clock=FakeClock()))

    assert wire.attempts == 1, f"a {cursor!r} cursor sent {wire.attempts} requests; it must end"
    assert len(pages) == 1
    assert isinstance(pages[0].terminal, Done), f"terminal was {pages[0].terminal!r}, want Done"


def test_an_empty_page_with_a_cursor_continues_the_walk() -> None:
    empty = {"markets": [], "next_cursor": "cursor-2"}
    terminal = fixture("gamma_markets_keyset_terminal_200.json")
    stages: list[Stage] = [(200, {}, empty), (200, {}, terminal)]

    with wired(sequence_handler(stages)) as wire:
        pages = walk(list_markets_keyset(wire.client, clock=FakeClock()))

    assert wire.attempts == 2, (
        f"the walk stopped after {wire.attempts} pages; an empty page with a cursor is not the end"
    )
    assert len(pages) == 2
    assert isinstance(pages[1].terminal, Done)


def test_a_repeated_page_is_a_top_level_stall() -> None:
    page = dict(fixture("gamma_markets_keyset_200.json"))
    page["next_cursor"] = "same-cursor"

    with wired(json_handler(page)) as wire:
        pages = walk(list_markets_keyset(wire.client, clock=FakeClock()))

    assert wire.attempts == 2, f"the stall was detected after {wire.attempts} requests, want 2"
    assert isinstance(pages[-1].terminal, CursorStalled), (
        f"terminal was {pages[-1].terminal!r}; a repeated page must surface as CursorStalled"
    )


def test_the_keyset_walk_never_sends_offset() -> None:
    terminal = fixture("gamma_markets_keyset_terminal_200.json")
    stages: list[Stage] = [
        (200, {}, fixture("gamma_markets_keyset_200.json")),
        (200, {}, terminal),
    ]

    with wired(sequence_handler(stages)) as wire:
        walk(list_markets_keyset(wire.client, clock=FakeClock()))

    sent = [sorted(request.url.params.keys()) for request in wire.requests]
    assert sent, "the walk sent no request at all"
    assert all("offset" not in names for names in sent), f"a keyset request carried offset: {sent}"


def test_offset_2001_is_refused_before_a_request() -> None:
    with (
        wired(json_handler(fixture("gamma_markets_keyset_terminal_200.json"))) as wire,
        pytest.raises(ValueError),
    ):
        asyncio.run(list_markets(wire.client, clock=FakeClock(), offset=2001))

    assert wire.attempts == 0, f"offset 2001 opened {wire.attempts} sockets; it must refuse first"
    assert wire.budget.charges == [], f"a refused offset charged {wire.budget.charges}"


def test_max_ids_plus_one_is_refused_before_a_socket_opens() -> None:
    ids = [str(index) for index in range(CLOB_BATCH_CAP + 1)]

    with (
        wired(error_handler("clob_batch_get_400.json"), base_url=CLOB_BASE) as wire,
        pytest.raises(ValueError),
    ):
        asyncio.run(get_books(wire.client, clock=FakeClock(), token_ids=ids))

    assert wire.attempts == 0, f"501 ids opened {wire.attempts} sockets; the cap must refuse first"
    assert wire.budget.charges == [], f"a refused batch charged {wire.budget.charges}"


def test_a_page_of_100_ids_is_charged_once() -> None:
    page = {"markets": [market(f"m-{index}") for index in range(100)]}
    budget = InProcessBudget(clock=FakeClock())

    with wired(json_handler(page), budget=budget) as wire:
        pages = walk(list_markets_keyset(wire.client, clock=FakeClock(), limit=100))

    assert sum(len(found.items) for found in pages) == 100
    charged = {pool: budget.charged(pool) for pool in ("gamma", "gamma:listing", "gamma:markets")}
    assert charged == {"gamma": 1, "gamma:listing": 1, "gamma:markets": 1}, (
        f"a 100-id page charged {charged}; the plan charges the page once per pool"
    )
    assert wire.attempts == 1


def test_a_v1_payload_yields_clob_token_ids_and_never_position_ids() -> None:
    payload = fixture("gamma_markets_keyset_200.json")["markets"][0]
    assert payload["version"] == "v1"
    clob_ids = json.loads(payload["clobTokenIds"])
    position_ids = list(payload["positionIds"])
    assert position_ids, "the fixture must populate positionIds for this case to mean anything"
    assert sorted(clob_ids) != sorted(position_ids)

    parsed = parse_market(payload, ts_recv_ms=TS)
    assert isinstance(parsed, MarketVersion), f"a valid v1 market refused: {parsed!r}"
    got = [outcome.token_id for outcome in parsed.outcomes]
    assert got == clob_ids, f"v1 market yielded {got}, want the clobTokenIds pair {clob_ids}"
    assert not set(got) & set(position_ids), f"v1 market leaked positionIds: {got}"

    parsed_v2 = parse_market(dict(payload, version="v2"), ts_recv_ms=TS)
    assert isinstance(parsed_v2, MarketVersion), f"a valid v2 market refused: {parsed_v2!r}"
    assert [outcome.token_id for outcome in parsed_v2.outcomes] == position_ids


def test_one_bad_market_does_not_abort_the_page() -> None:
    bad = market("bad-1", outcomes='["Yes"', outcomePrices='["0.5", "0.5"]')
    assert isinstance(parse_market(bad, ts_recv_ms=TS), Refusal), "the bad market must be refused"
    page = {"markets": [market("good-1"), bad, market("good-2")]}

    with wired(json_handler(page)) as wire:
        pages = walk(list_markets_keyset(wire.client, clock=FakeClock()))

    items = [item for found in pages for item in found.items]
    refused = [item for item in items if isinstance(item, Refusal)]
    parsed = [item for item in items if isinstance(item, MarketVersion)]
    assert len(items) == 3, f"the page yielded {len(items)} items for 3 markets: {items!r}"
    assert len(refused) == 1, f"want exactly one Refusal, got {len(refused)}: {items!r}"
    assert len(parsed) == 2, f"the bad market aborted its neighbours; only {len(parsed)} parsed"


def test_non_object_elements_refuse_only_themselves_and_the_walk_continues() -> None:
    page: dict[str, Any] = {
        "markets": [None, "text", 42, [], market("good-1"), market("good-2")],
        "next_cursor": "cursor-2",
    }
    terminal = fixture("gamma_markets_keyset_terminal_200.json")
    stages: list[Stage] = [(200, {}, page), (200, {}, terminal)]

    with wired(sequence_handler(stages)) as wire:
        pages = walk(list_markets_keyset(wire.client, clock=FakeClock()))

    assert wire.attempts == 2, f"the malformed page ended the walk after {wire.attempts} requests"
    assert len(pages) == 2
    first = pages[0]
    assert not isinstance(first.terminal, PageRefused), (
        f"one non-object element refused the whole page: {first.terminal!r}"
    )
    assert first.terminal is None, f"the walk stopped early with {first.terminal!r}"
    assert len(first.items) == 6, (
        f"the page yielded {len(first.items)} items; each element keeps its slot: {first.items!r}"
    )
    assert [isinstance(item, Refusal) for item in first.items] == [True] * 4 + [False] * 2, (
        f"the bad elements must be Refusals in place: {first.items!r}"
    )
    good = [item for item in first.items if isinstance(item, MarketVersion)]
    assert [market.venue_market_id for market in good] == ["good-1", "good-2"], (
        f"the parseable markets beside the bad ones were lost: {good!r}"
    )
    assert isinstance(pages[1].terminal, Done), f"the walk ended as {pages[1].terminal!r}"


def test_an_event_nested_market_without_accepting_orders_is_incomplete() -> None:
    nested = fixture("gamma_events_200.json")[0]["markets"][0]
    assert "acceptingOrders" not in nested, "the captured nested market must omit the field"

    report = read_tradability(nested, nested_in_event=True)
    assert isinstance(report, TradabilityReport), f"a nested market refused outright: {report!r}"
    assert report.tradability is Tradability.INCOMPLETE, (
        f"an absent acceptingOrders read {report.tradability}; the plan says INCOMPLETE"
    )
    assert report.tradability.value != "UNTRADABLE", (
        "an absent field is missing information, not a refusal to trade"
    )
    assert "acceptingOrders" in report.incomplete_fields, (
        f"the missing field is not named: {report.incomplete_fields}"
    )

    fetched = parse_market(market("239826"), ts_recv_ms=TS)
    assert isinstance(fetched, MarketVersion), f"the /markets shape refused: {fetched!r}"


@pytest.mark.parametrize("value", ["69", "69.0", 69, 69.0])
def test_the_69_sentinel_never_becomes_a_price(value: object) -> None:
    assert proposed_price_micros(value) is None, (
        f"proposed_price_micros({value!r}) is a price; 69 is the sentinel and decodes to None"
    )


def test_the_69_sentinel_does_not_survive_a_resolution_payload() -> None:
    for name in ("data_resolutions_200.json", "data_resolutions_split_200.json"):
        payload = fixture(name)
        assert str(payload["proposed_price"]).startswith("69"), f"{name} lost its sentinel"

        resolution = parse_resolution(payload, ts_recv_ms=TS)
        assert isinstance(resolution, Resolution), f"{name} refused: {resolution!r}"
        assert resolution.proposed_price is None, (
            f"{name} carried proposed_price {resolution.proposed_price}; 69 must never reach micros"
        )

    assert proposed_price_micros("0.5") == 500_000
    assert proposed_price_micros(1) == 1_000_000


def test_the_trailing_terminal_price_point_is_dropped() -> None:
    payload = fixture("data_prices_history_200.json")
    raw = payload["history"]
    assert raw[-1]["resolution_seconds"] == 0, "the fixture must end with a terminal point"
    assert all(point["resolution_seconds"] != 0 for point in raw[:-1])

    points = parse_price_history(payload, ts_recv_ms=TS)
    assert not isinstance(points, Refusal), f"the series refused: {points!r}"
    assert len(points) == len(raw) - 1, (
        f"kept {len(points)} of {len(raw)} points; exactly the trailing terminal point is dropped"
    )
    assert all(point.resolution_seconds != 0 for point in points)
    stamps = [point.ts_ms for point in points]
    assert stamps == sorted(stamps), f"the kept points are out of order: {stamps}"


def test_a_split_resolution_is_symmetric() -> None:
    resolution = parse_resolution(fixture("data_resolutions_split_200.json"), ts_recv_ms=TS)

    assert isinstance(resolution, Resolution), f"the split resolution refused: {resolution!r}"
    assert resolution.payouts_micro_usdc == (500_000, 500_000), (
        f"payouts were {resolution.payouts_micro_usdc}; they are per-share micro-USDC, undivided"
    )
    assert resolution.symmetric_payout is True, (
        f"symmetric_payout was {resolution.symmetric_payout!r} for a 50-50 split"
    )

    binary = parse_resolution(fixture("data_resolutions_200.json"), ts_recv_ms=TS)
    assert isinstance(binary, Resolution)
    assert binary.payouts_micro_usdc == (1_000_000, 0)
    assert binary.symmetric_payout is False, (
        f"a 1-0 resolution read symmetric_payout {binary.symmetric_payout!r}"
    )


def test_a_425_honours_retry_after() -> None:
    captured = fixture("polymarket_425_retry_after.json")
    header = float(captured["headers"]["retry-after"])
    stages: list[Stage] = [
        (captured["http_status"], captured["headers"], captured["body"]),
        (200, {}, {"markets": []}),
    ]

    with wired(sequence_handler(stages), base_url=CLOB_BASE) as wire:
        result = asyncio.run(
            wire.client.request(CLOB_BOOK, path="/book", query=(("token_id", "1"),))
        )

    assert result.status == 200, f"the retry after 425 did not reach 200, got {result.status}"
    assert wire.attempts == 2
    assert wire.sleeps.delays and wire.sleeps.delays[0] >= header, (
        f"waited {wire.sleeps.delays}; 425 asked for {header}s"
    )


def test_a_non_finite_retry_after_falls_back_to_jitter() -> None:
    stages: list[Stage] = [(425, {"retry-after": "inf"}, {}), (200, {}, {"markets": []})]

    with wired(sequence_handler(stages), policy=JITTER) as wire:
        result = asyncio.run(wire.client.request(GAMMA_MARKETS, path="/markets"))

    assert result.status == 200, f"an unparseable Retry-After stopped the retry: {result.status}"
    assert wire.attempts == 2
    assert wire.sleeps.delays, "a 425 must wait before its retry"
    waited = wire.sleeps.delays[0]
    assert math.isfinite(waited), f"non-finite wait {waited!r} from an unparseable header"
    assert 0.0 <= waited <= JITTER.max_delay_s, (
        f"waited {waited}s from a non-finite header; the policy caps at {JITTER.max_delay_s}s"
    )


JSON_SCALARS = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-(10**12), max_value=10**12),
    st.floats(allow_nan=False, allow_infinity=False),
    st.text(max_size=8),
)
JSON_VALUES = st.recursive(
    JSON_SCALARS,
    lambda children: st.one_of(
        st.lists(children, max_size=3),
        st.dictionaries(st.text(max_size=6), children, max_size=3),
    ),
    max_leaves=5,
)
JSON_OBJECTS = st.dictionaries(st.text(max_size=6), JSON_VALUES, max_size=4)

PARSER_NAMES = (
    "parse_market",
    "parse_event",
    "parse_event_market",
    "parse_book",
    "parse_books",
    "parse_price_history",
    "parse_tokens",
    "parse_resolution",
    "read_tradability",
    "proposed_price_micros",
    "page_items",
    "next_cursor",
)


def call_parser(name: str, value: object) -> object:
    function = getattr(polymarket_parse, name)
    if name in ("proposed_price_micros", "page_items", "next_cursor"):
        return function(value)
    if name == "read_tradability":
        return function(value, nested_in_event=True)
    return function(value, ts_recv_ms=TS)


@pytest.mark.parametrize("name", PARSER_NAMES)
@given(JSON_OBJECTS)
@settings(max_examples=25, deadline=None)
def test_no_parser_raises_on_a_generated_json_object(name: str, payload: dict[str, Any]) -> None:
    result = call_parser(name, payload)
    assert not isinstance(result, BaseException), f"{name} raised {result!r} on {payload!r}"


@pytest.mark.parametrize("name", PARSER_NAMES)
@given(JSON_VALUES)
@settings(max_examples=25, deadline=None)
def test_no_parser_raises_on_a_generated_json_value(name: str, value: Any) -> None:
    result = call_parser(name, value)
    assert not isinstance(result, BaseException), f"{name} raised {result!r} on {value!r}"


def test_the_named_parsers_agree_on_the_captured_fixtures() -> None:
    event = fixture("gamma_events_200.json")[0]
    assert isinstance(parse_event(event, ts_recv_ms=TS), PolymarketEvent)
    assert isinstance(parse_event_market(event["markets"][0], ts_recv_ms=TS), EventMarket)
    assert isinstance(parse_book(fixture("clob_book_200.json"), ts_recv_ms=TS), BookView)
    books = parse_books(fixture("clob_books_200.json"), ts_recv_ms=TS)
    assert not isinstance(books, Refusal) and len(books) == 2
    tokens = parse_tokens(fixture("data_tokens_200.json"), ts_recv_ms=TS)
    assert not isinstance(tokens, Refusal) and tokens
    page = page_items(fixture("gamma_markets_keyset_200.json"))
    assert not isinstance(page, Refusal) and page[0]["id"] == "559651"
    assert next_cursor(fixture("gamma_markets_keyset_terminal_200.json")) is None


def test_the_wire_harness_records_the_attempt_it_was_asked_for() -> None:
    with wired(json_handler({"markets": []})) as wire:
        asyncio.run(wire.client.request(GAMMA_MARKETS, path="/markets"))

    assert wire.attempts == 1
    assert wire.requests[0].url.params.get("limit") is None
    assert PageRefused(status=422, reason="offset").status == 422
