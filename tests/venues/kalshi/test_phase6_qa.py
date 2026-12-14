import asyncio
import base64
import contextlib
import json
import types
from collections import UserDict
from collections.abc import AsyncIterator, Callable, Iterator
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa
from pydantic import ValidationError

from pme.contracts import (
    BookView,
    Comparator,
    GroupRole,
    MarketVersion,
    ReasonCode,
    Refusal,
    TickRange,
    Trade,
    is_on_tick,
    parse_count_micros,
)
from pme.platform.clock import FakeClock
from pme.platform.http import close_shared_client, shared_client
from pme.platform.pagination import (
    CursorStalled,
    Done,
    ExhaustedReason,
    NextQuery,
    Page,
    PaginationState,
    advance,
)
from pme.platform.retry import RetryPolicy
from pme.platform.settings import Settings, settings
from pme.venues.kalshi.auth import (
    ACCESS_KEY_HEADER,
    ACCESS_SIGNATURE_HEADER,
    ACCESS_TIMESTAMP_HEADER,
    Signer,
    presign_string,
)
from pme.venues.kalshi.client import (
    KalshiClient,
    KalshiResponse,
    decode_error,
    format_path,
)
from pme.venues.kalshi.limits import (
    ENDPOINT_COSTS,
    MARKET_ORDERBOOK,
    MARKETS,
    Endpoint,
    InProcessBudget,
)
from pme.venues.kalshi.parse import (
    contract_qty_micros,
    parse_candlestick,
    parse_event,
    parse_market,
    parse_orderbook,
    parse_resolution,
    parse_trade,
)

FIXTURES = Path(__file__).parent / "fixtures"
BASE_URL = "https://api.elections.kalshi.com/trade-api/v2"
QA_BASE = "https://qa.phase6.example.test/trade-api/v2"
TS_MS = 1_700_000_000_000
MARKETS_PATH = "/trade-api/v2/markets"
SALT = padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH)
HANG_BOUND_S = 0.4
FAST_POLICY = RetryPolicy(max_attempts=2, base_delay_s=0.001, max_delay_s=0.001)


def fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


def fixture_bytes(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def micros(text: str) -> int:
    return int(Decimal(text) * 1_000_000)


def write_pem(directory: Path, name: str, key: Any) -> Path:
    path = directory / name
    path.write_bytes(
        key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
    )
    return path


def version_with(*bands: TickRange, tick_micros: int | None = None) -> MarketVersion:
    return MarketVersion(
        venue="kalshi",
        venue_market_id="KXQA-1",
        market_type="binary",
        group_role=GroupRole.WHOLE,
        comparator=Comparator.EQ,
        time_basis="instant",
        tick_micros=tick_micros if tick_micros is not None else min(b.step_micros for b in bands),
        tick_ranges=bands,
    )


def test_tick_at_is_total_at_the_domain_edges_and_refuses_a_gap_price() -> None:
    banded = version_with(
        TickRange(start_micros=0, end_micros=500_000, step_micros=10_000),
        TickRange(start_micros=500_000, end_micros=1_000_000, step_micros=1_000),
    )
    assert banded.tick_at(0) == 10_000, "a price at 0 is inside the lower band"
    shared = banded.tick_at(500_000)
    assert shared == 1_000, "half-open bands: the boundary belongs to the upper band"
    assert banded.tick_at(499_999) == 10_000, "one micro below the boundary stays lower"
    assert banded.tick_at(1_000_000) == 1_000, "1.000000 is legal and the top band owns it"

    gapped = version_with(
        TickRange(start_micros=0, end_micros=300_000, step_micros=10_000),
        TickRange(start_micros=700_000, end_micros=1_000_000, step_micros=1_000),
    )
    for price in (400_000, 300_000, 699_999):
        refused = gapped.tick_at(price)
        assert isinstance(refused, Refusal), f"{price} fell through to {refused!r} instead"
        assert refused.reason is ReasonCode.TICK_UNKNOWN
    scalar_only = version_with(tick_micros=10_000)
    assert scalar_only.tick_at(1_000_000) == scalar_only.tick_at(0) == 10_000


def test_tick_at_answers_the_step_and_leaves_the_on_grid_test_to_is_on_tick() -> None:
    off_grid = version_with(TickRange(start_micros=0, end_micros=500_000, step_micros=30_000))
    step = off_grid.tick_at(490_000)

    assert step == 30_000, "the band's step is answered with no grid check of its own"
    assert isinstance(step, int)
    assert is_on_tick(490_000, step) is False, "490000 is not a multiple of 30000"
    assert 500_000 % 30_000 != 0, "so the band's own width carries an off-grid top price"


def test_the_band_validator_refuses_a_contradicted_scalar_an_overlap_and_a_zero_width() -> None:
    with pytest.raises(ValueError, match="smallest band step"):
        version_with(
            TickRange(start_micros=0, end_micros=500_000, step_micros=10_000),
            TickRange(start_micros=500_000, end_micros=1_000_000, step_micros=1_000),
            tick_micros=10_000,
        )
    with pytest.raises(ValueError, match="overlap"):
        version_with(
            TickRange(start_micros=0, end_micros=500_000, step_micros=10_000),
            TickRange(start_micros=499_999, end_micros=1_000_000, step_micros=1_000),
        )
    with pytest.raises(ValueError, match="ascending"):
        version_with(
            TickRange(start_micros=500_000, end_micros=1_000_000, step_micros=1_000),
            TickRange(start_micros=0, end_micros=500_000, step_micros=10_000),
        )
    with pytest.raises(ValueError, match="empty"):
        TickRange(start_micros=1_000, end_micros=1_000, step_micros=10_000)
    twice = TickRange(start_micros=0, end_micros=500_000, step_micros=10_000)
    with pytest.raises(ValueError, match="overlap"):
        version_with(twice, twice)


def test_the_derived_ask_comes_from_the_highest_no_bid_and_not_the_lowest() -> None:
    payload = fixture("orderbook_depth_3.json")
    view = parse_orderbook(payload, market_id="KXQA-1", ts_recv_ms=1)
    assert isinstance(view, BookView)

    no = [micros(price) for price, _count in payload["orderbook_fp"]["no_dollars"]]
    assert no == sorted(no), "the captured NO side is ascending, so its best stands last"
    assert view.best_ask == 1_000_000 - max(no) == 310_000
    inverted = 1_000_000 - min(no)
    assert view.best_ask != inverted, (
        f"the lowest NO bid {min(no)} was used: that prices the ask at {inverted} "
        f"instead of {1_000_000 - max(no)}"
    )
    only_low = {
        "orderbook_fp": {"yes_dollars": [["0.2800", "1.00"]], "no_dollars": [["0.6700", "1.00"]]}
    }
    priced = parse_orderbook(only_low, market_id="KXQA-1", ts_recv_ms=1)
    assert isinstance(priced, BookView)
    assert priced.best_ask == 330_000


def test_a_crossed_book_is_flagged_and_a_one_dollar_no_bid_prices_a_free_offer() -> None:
    crossed = parse_orderbook(
        {
            "orderbook_fp": {
                "yes_dollars": [["0.5000", "10.00"]],
                "no_dollars": [["0.6000", "10.00"]],
            }
        },
        market_id="KXQA-1",
        ts_recv_ms=1,
    )
    assert isinstance(crossed, BookView)
    assert (crossed.best_bid, crossed.best_ask) == (500_000, 400_000)
    assert crossed.crossed is True, "a 0.40 ask against a 0.50 bid was reported uncrossed"

    free = parse_orderbook(
        {
            "orderbook_fp": {
                "yes_dollars": [["0.5000", "10.00"]],
                "no_dollars": [["1.0000", "10.00"]],
            }
        },
        market_id="KXQA-1",
        ts_recv_ms=1,
    )
    assert isinstance(free, BookView)
    assert (free.best_ask, free.crossed) == (0, True)


PAGE_ENDPOINT = "/markets"
PAGE_QUERY = "limit=100&status=active"


def page(ids: tuple[str, ...], cursor: str | None, next_cursor: str | None) -> Page:
    return Page(
        endpoint=PAGE_ENDPOINT,
        canonical_query=PAGE_QUERY,
        cursor=cursor,
        next_cursor=next_cursor,
        ids=ids,
    )


def walk(steps: Iterator[Page], limit: int = 8) -> list[NextQuery | Done | CursorStalled]:
    state = PaginationState(endpoint=PAGE_ENDPOINT, canonical_query=PAGE_QUERY)
    results: list[NextQuery | Done | CursorStalled] = []
    for supplied in steps:
        result = advance(state, supplied)
        results.append(result)
        if not isinstance(result, NextQuery):
            return results
        state = result.state
        if len(results) >= limit:
            return results
    return results


def test_a_repeated_page_with_the_same_ids_stalls_after_one_request() -> None:
    results = walk(page(("A", "B"), "c1", "c1") for _ in range(6))
    shapes = [type(result).__name__ for result in results]

    assert shapes == ["NextQuery", "CursorStalled"], shapes
    final = results[-1]
    assert isinstance(final, CursorStalled)
    assert final.reason in {"repeated_page", "no_new_ids"}, final
    assert final.state.pages == 2, "the guard must stop at the second page, not the sixth"


def test_a_repeat_with_a_permuted_or_swapped_id_set_stalls() -> None:
    permuted = walk(iter([page(("A", "B"), "c1", "c1"), page(("B", "A"), "c1", "c1")]))
    final = permuted[-1]
    assert isinstance(final, CursorStalled), permuted
    assert final.reason == "no_new_ids"

    middled = walk(iter([page(("A", "B", "C"), None, "c1"), page(("A", "X", "C"), "c1", "c2")]))
    assert isinstance(middled[-1], NextQuery), middled
    assert middled[-1].state.pages == 2


def test_a_genuinely_advancing_three_page_walk_terminates_on_cursor_empty() -> None:
    results = walk(
        iter(
            [
                page(("A", "B"), None, "c1"),
                page(("C", "D"), "c1", "c2"),
                page(("E",), "c2", None),
            ]
        )
    )
    shapes = [type(result).__name__ for result in results]

    assert shapes == ["NextQuery", "NextQuery", "Done"], shapes
    final = results[-1]
    assert isinstance(final, Done)
    assert final.exhausted_reason is ExhaustedReason.CURSOR_EMPTY
    assert final.state.pages == 3
    assert final.state.seen_ids == frozenset({"A", "B", "C", "D", "E"})


def test_a_page_with_no_items_and_a_non_empty_cursor_stalls() -> None:
    results = walk(iter([page((), None, "c1"), page((), "c1", "c2"), page((), "c2", "c3")]))
    final = results[-1]

    assert isinstance(final, CursorStalled), results
    assert final.reason == "no_new_ids"
    assert final.state.pages == 2


def test_a_first_page_that_returns_the_cursor_it_was_asked_by_stalls() -> None:
    results = walk(iter([page(("A",), "c1", "c1"), page(("A",), "c1", "c1")]))

    assert isinstance(results[-1], CursorStalled), results
    assert sum(isinstance(result, NextQuery) for result in results) == 1

    immediate = walk(iter([page(("A",), None, None)]))
    done = immediate[-1]
    assert isinstance(done, Done)
    assert done.exhausted_reason is ExhaustedReason.CURSOR_EMPTY
    assert done.state.pages == 1


def test_a_shifting_page_advances_forever_and_the_guard_has_no_page_cap() -> None:
    rows = [("r1", "r2", "r3"), ("r2", "r3", "r4"), ("r3", "r4", "r5"), ("r4", "r5", "r6")]
    steps = [page(rows[0], None, "c1")]
    steps += [page(rows[index], f"c{index}", f"c{index + 1}") for index in range(1, 4)]

    results = walk(iter(steps), limit=10)
    final = results[-1]

    assert all(isinstance(result, NextQuery) for result in results), results
    assert isinstance(final, NextQuery)
    assert final.state.pages == 4
    assert len(final.state.seen_ids) == 6, "every row is banked, and the walk never ends"


ONE_TOKEN = Endpoint(name="/qa-one", cost_tokens=1)
TEN_TOKENS = Endpoint(name="/qa-ten", cost_tokens=10)


def test_concurrent_acquires_never_admit_more_than_the_bucket_capacity() -> None:
    admitted: list[int] = []

    async def run() -> int:
        budget = InProcessBudget(capacity_tokens_per_s=10, clock=FakeClock())

        async def one(index: int) -> None:
            await budget.acquire(ONE_TOKEN)
            admitted.append(index)

        gathered = asyncio.gather(*(one(index) for index in range(50)))
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(gathered, timeout=HANG_BOUND_S)
        return len(admitted)

    admitted_count = asyncio.run(run())

    assert admitted_count == 10, (
        f"{admitted_count} of 50 acquires were admitted against a capacity of 10 tokens"
    )


def test_a_request_that_costs_more_than_the_bucket_raises_rather_than_waiting() -> None:
    huge = Endpoint(name="/qa-huge", cost_tokens=11)

    async def run() -> None:
        budget = InProcessBudget(capacity_tokens_per_s=10, clock=FakeClock())
        await asyncio.wait_for(budget.acquire(huge), timeout=HANG_BOUND_S)

    with pytest.raises(ValueError, match="over a capacity of"):
        asyncio.run(run())


def test_a_long_idle_does_not_bank_a_burst_above_capacity() -> None:
    clock = FakeClock()
    budget = InProcessBudget(capacity_tokens_per_s=10, clock=clock)

    async def drain_then_idle() -> float:
        await budget.acquire(TEN_TOKENS)
        clock.advance(100_000.0)
        budget._refill()
        return budget._tokens

    assert asyncio.run(drain_then_idle()) == 10.0, "idle time banked more than the bucket holds"


def test_a_stalled_monotonic_clock_makes_acquire_wait_with_no_upper_bound() -> None:

    async def run() -> None:
        budget = InProcessBudget(capacity_tokens_per_s=10, clock=FakeClock())
        await budget.acquire(TEN_TOKENS)
        await asyncio.wait_for(budget.acquire(ONE_TOKEN), timeout=0.2)

    with pytest.raises(TimeoutError):
        asyncio.run(run())


class CountingBudget:
    def __init__(self) -> None:
        self.charges: list[tuple[str, int]] = []

    async def acquire(self, endpoint: Endpoint, items: int = 1) -> None:
        self.charges.append((endpoint.name, items))


def status_responder(code: int) -> Callable[[httpx.Request], httpx.Response]:

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(code, json={"code": "refused"})

    return handler


def probe(
    handler: Callable[[httpx.Request], httpx.Response],
    endpoint: Endpoint = ENDPOINT_COSTS,
    *,
    max_bytes: int = 8 * 1024 * 1024,
    signer: Signer | None = None,
    **get_kwargs: Any,
) -> tuple[Any, CountingBudget, list[httpx.Request], list[BaseException]]:
    seen: list[httpx.Request] = []
    escaped: list[BaseException] = []

    def record(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request)

    mock = httpx.AsyncClient(transport=httpx.MockTransport(record), base_url=QA_BASE)
    budget = CountingBudget()

    async def go() -> Any:
        client = KalshiClient(
            QA_BASE,
            budget,
            FakeClock(),
            signer=signer,
            client=mock,
            policy=FAST_POLICY,
            max_bytes=max_bytes,
        )
        try:
            return await asyncio.wait_for(client.get(endpoint, **get_kwargs), timeout=5.0)
        except BaseException as exc:
            escaped.append(exc)
            return None
        finally:
            await mock.aclose()

    return asyncio.run(go()), budget, seen, escaped


REDIRECT_LOCATION = "https://elsewhere.example.test/trade-api/v2/markets"
REDIRECT_BODY = b"<html>moved</html>"


def test_a_302_is_answered_once_and_never_followed() -> None:
    result, _budget, seen, escaped = probe(
        lambda _request: httpx.Response(
            302, headers={"Location": REDIRECT_LOCATION}, content=REDIRECT_BODY
        )
    )

    assert escaped == [], escaped
    assert len(seen) == 1, f"the redirect was followed: {[str(request.url) for request in seen]}"
    assert isinstance(result, KalshiResponse), (
        f"a 302 arrived as {type(result).__name__}, so neither the status nor the Location "
        f"reaches the caller who has to act on the redirect: {getattr(result, 'detail', None)}"
    )
    assert result.status == 302
    assert result.headers["location"] == REDIRECT_LOCATION
    assert result.payload == {}, f"a non-object redirect body became {result.payload!r}"
    assert result.raw == REDIRECT_BODY, "the redirect body is not the exact bytes the venue sent"


def test_no_retry_fires_on_a_permanent_4xx_and_a_429_retries() -> None:
    for status in (400, 401, 403, 404, 409):
        result, budget, seen, escaped = probe(status_responder(status))
        assert escaped == [], escaped
        assert len(seen) == 1, f"a {status} was retried: {len(seen)} requests"
        assert budget.charges == [(ENDPOINT_COSTS.name, 1)], f"a {status} was charged twice"
        assert isinstance(result, KalshiResponse)
        assert result.status == status

    retried, charges, requests, _escaped = probe(
        lambda _request: httpx.Response(429, json={"code": "rate_limited"})
    )
    assert len(requests) == 2 == len(charges.charges), "a 429 must be retried and re-charged"
    assert isinstance(retried, KalshiResponse)
    assert retried.status == 429


def test_an_exhausted_429_whose_body_is_not_json_is_still_reported_as_a_429() -> None:
    result, _charges, requests, _escaped = probe(
        lambda _request: httpx.Response(429, content=b"<html>slow down</html>")
    )

    assert len(requests) == 2, "the retry policy is spent and the status is the answer"
    assert isinstance(result, KalshiResponse), (
        f"a 429 with a non-JSON body came back as {type(result).__name__} "
        f"({getattr(result, 'reason', None)}: {getattr(result, 'detail', None)}), "
        "so the status never reaches the caller"
    )
    assert result.status == 429


def test_raw_is_the_exact_byte_body_including_multibyte_characters() -> None:
    body = '{"markets":[],"note":"\u00e9\u4e2d\U0001f600"}\n'.encode()

    result, _charges, _requests, escaped = probe(
        lambda _request: httpx.Response(200, content=body), ENDPOINT_COSTS, authenticated=False
    )

    assert escaped == [], escaped
    assert isinstance(result, KalshiResponse)
    assert result.raw == body
    assert json.dumps(result.payload).encode() != body


def test_an_oversized_body_stops_reading_at_the_first_chunk_past_the_cap() -> None:
    pulled: list[int] = []

    async def body() -> AsyncIterator[bytes]:
        for index in range(20):
            pulled.append(index)
            yield b"x" * 10

    result, _charges, requests, escaped = probe(
        lambda _request: httpx.Response(200, content=body()), ENDPOINT_COSTS, max_bytes=25
    )

    assert result is None and len(requests) == 1
    assert len(escaped) == 1, escaped
    assert type(escaped[0]).__name__ == "ResponseTooLarge", escaped[0]
    assert len(pulled) == 3, f"{len(pulled)} of 20 chunks were read past a 25 byte cap"


def test_a_path_parameter_cannot_change_the_route_it_is_substituted_into() -> None:
    client = httpx.AsyncClient(base_url=QA_BASE)
    try:
        try:
            path = format_path(MARKET_ORDERBOOK, ticker="..")
        except ValueError:
            return
        route = client.build_request("GET", path).url.path
    finally:
        asyncio.run(client.aclose())

    raise AssertionError(
        f"format_path accepted ticker='..' and produced {path!r}, which httpx routes to "
        f"{route!r} instead of {MARKET_ORDERBOOK.name!r}"
    )


def test_a_public_market_data_get_carries_no_access_header_by_default() -> None:
    signer = Signer("qa-key-id", ed25519.Ed25519PrivateKey.generate(), FakeClock(now=1.0))

    result, _charges, seen, escaped = probe(
        lambda _request: httpx.Response(200, json={"markets": []}),
        MARKETS,
        signer=signer,
        query={"limit": 1},
    )

    assert escaped == [], escaped
    assert isinstance(result, KalshiResponse)
    assert ACCESS_KEY_HEADER not in seen[0].headers, (
        "a public market-data GET carried KALSHI-ACCESS-KEY without the caller asking to sign"
    )
    assert ACCESS_SIGNATURE_HEADER not in seen[0].headers


def test_presign_drops_the_query_and_fragment_and_never_repairs_a_missing_prefix() -> None:
    absolute = "https://api.elections.kalshi.com/trade-api/v2/markets"
    for shaped in (
        f"{absolute}?limit=1",
        f"{absolute}?q=a%3Fb&cursor=x%26y",
        f"{absolute}?limit=1#frag",
        "/trade-api/v2/markets?limit=1#frag",
    ):
        assert presign_string(TS_MS, "get", shaped) == "1700000000000GET/trade-api/v2/markets"
    assert presign_string(TS_MS, "GET", "/markets") == "1700000000000GET/markets"
    with pytest.raises(ValueError, match="absolute"):
        presign_string(TS_MS, "GET", "")


def test_the_pss_salt_is_the_digest_length_and_not_a_longer_one(tmp_path: Path) -> None:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    signer = Signer.from_path("qa-key", write_pem(tmp_path, "rsa.pem", key), FakeClock())
    message = presign_string(TS_MS, "GET", MARKETS_PATH).encode()
    signature = base64.b64decode(signer.sign(TS_MS, "GET", MARKETS_PATH))

    key.public_key().verify(signature, message, SALT, hashes.SHA256())
    for salt_length in (20, 48):
        wrong = padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=salt_length)
        with pytest.raises(InvalidSignature):
            key.public_key().verify(signature, message, wrong, hashes.SHA256())


def test_a_pkcs8_key_is_classified_by_its_parsed_type_and_not_its_banner(tmp_path: Path) -> None:
    rsa_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    rsa_pem = write_pem(tmp_path, "rsa.pem", rsa_key)
    ed_key = ed25519.Ed25519PrivateKey.generate()
    ed_pem = write_pem(tmp_path, "ed.pem", ed_key)
    for path in (rsa_pem, ed_pem):
        assert b"BEGIN PRIVATE KEY" in path.read_bytes()
        assert b"RSA" not in path.read_bytes().split(b"\n")[0]

    message = presign_string(TS_MS, "GET", MARKETS_PATH).encode()
    rsa_signature = base64.b64decode(
        Signer.from_path("qa", rsa_pem, FakeClock()).sign(TS_MS, "GET", MARKETS_PATH)
    )
    assert len(rsa_signature) == 256, "a 2048-bit RSA signature is 256 bytes"
    rsa_key.public_key().verify(rsa_signature, message, SALT, hashes.SHA256())

    ed_signature = base64.b64decode(
        Signer.from_path("qa", ed_pem, FakeClock()).sign(TS_MS, "GET", MARKETS_PATH)
    )
    assert len(ed_signature) == 64, "Ed25519 emits 64 bytes; an RSA signature would not"
    ed_key.public_key().verify(ed_signature, message)
    with pytest.raises(InvalidSignature):
        ed_key.public_key().verify(ed_signature[:-1] + bytes([ed_signature[-1] ^ 0xFF]), message)


def test_a_pem_whose_banner_lies_never_loads_as_the_algorithm_it_names(tmp_path: Path) -> None:
    key = ed25519.Ed25519PrivateKey.generate()
    honest = key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    lying = honest.replace(b"BEGIN PRIVATE KEY", b"BEGIN RSA PRIVATE KEY").replace(
        b"END PRIVATE KEY", b"END RSA PRIVATE KEY"
    )
    path = tmp_path / "lying.pem"
    path.write_bytes(lying)
    assert b"BEGIN RSA PRIVATE KEY" in lying

    with pytest.raises(ValueError):
        Signer.from_path("qa", path, FakeClock())


PARSERS: list[tuple[str, Callable[..., Any], dict[str, Any]]] = [
    ("parse_market", parse_market, {"ts_recv_ms": 1}),
    ("parse_event", parse_event, {"ts_recv_ms": 1}),
    ("parse_trade", parse_trade, {"ts_recv_ms": 1}),
    ("parse_resolution", parse_resolution, {"ts_recv_ms": 1}),
    ("parse_orderbook", parse_orderbook, {"market_id": "KXQA-1", "ts_recv_ms": 1}),
    ("parse_candlestick", parse_candlestick, {"market_id": "KXQA-1"}),
]


@pytest.mark.parametrize(("name", "parser", "kwargs"), PARSERS)
@pytest.mark.parametrize("payload", [None, [], "hello", 7, ()])
def test_no_parser_raises_on_a_payload_that_is_not_a_mapping(
    name: str, parser: Callable[..., Any], kwargs: dict[str, Any], payload: object
) -> None:
    try:
        result = parser(payload, **kwargs)
    except Exception as exc:
        raise AssertionError(
            f"{name}({payload!r}) raised {type(exc).__name__}: {exc}. The contract is a Refusal."
        ) from None
    assert isinstance(result, (Refusal, type(None))), f"{name} returned {result!r}"


def entry(
    label: str,
    parser: Callable[..., Any],
    payload: Any,
    reason: ReasonCode,
    **kwargs: Any,
) -> Any:
    return pytest.param(parser, payload, reason, kwargs, id=label)


def malformed_cases() -> list[Any]:
    market = fixture("markets_limit_1.json")["markets"][0]
    trade = fixture("trades_page.json")["trades"][0]
    settled = fixture("market_settled.json")["markets"][0]
    band = {"start": "0.0000", "end": "1.0000", "step": "0.0100"}
    book = {"market_id": "KXQA-1", "ts_recv_ms": 1}
    return [
        entry(
            "price above the domain",
            parse_market,
            dict(market, price_ranges=[{**band, "end": "1.5000"}]),
            ReasonCode.TICK_OFF_GRID,
            ts_recv_ms=1,
        ),
        entry(
            "nan strike",
            parse_market,
            dict(market, strike_type="greater", floor_strike=float("nan")),
            ReasonCode.TICK_OFF_GRID,
            ts_recv_ms=1,
        ),
        entry(
            "bool strike",
            parse_market,
            dict(market, strike_type="greater", floor_strike=True),
            ReasonCode.TICK_OFF_GRID,
            ts_recv_ms=1,
        ),
        entry(
            "band value is a float",
            parse_market,
            dict(market, price_ranges=[{**band, "start": 0.0}]),
            ReasonCode.TICK_OFF_GRID,
            ts_recv_ms=1,
        ),
        entry(
            "band missing a step",
            parse_market,
            dict(market, price_ranges=[{"start": "0.0", "end": "1.0"}]),
            ReasonCode.TICK_OFF_GRID,
            ts_recv_ms=1,
        ),
        entry(
            "price_ranges is an object",
            parse_market,
            dict(market, price_ranges={"a": 1}),
            ReasonCode.TICK_UNKNOWN,
            ts_recv_ms=1,
        ),
        entry(
            "overlapping bands",
            parse_market,
            dict(market, price_ranges=[band, {**band, "start": "0.5"}]),
            ReasonCode.TICK_OFF_GRID,
            ts_recv_ms=1,
        ),
        entry("no orderbook_fp", parse_orderbook, {"orderbook": {}}, ReasonCode.NO_BOOK, **book),
        entry(
            "orderbook_fp is a list",
            parse_orderbook,
            {"orderbook_fp": []},
            ReasonCode.NO_BOOK,
            **book,
        ),
        entry(
            "count of 1e999998",
            parse_orderbook,
            {"orderbook_fp": {"yes_dollars": [["0.3000", "1e999998"]], "no_dollars": []}},
            ReasonCode.TICK_OFF_GRID,
            **book,
        ),
        entry(
            "negative count",
            parse_orderbook,
            {"orderbook_fp": {"yes_dollars": [["0.3000", "-1.00"]], "no_dollars": []}},
            ReasonCode.TICK_OFF_GRID,
            **book,
        ),
        entry(
            "price of 1.5000",
            parse_orderbook,
            {"orderbook_fp": {"yes_dollars": [["1.5000", "1.00"]], "no_dollars": []}},
            ReasonCode.TICK_OFF_GRID,
            **book,
        ),
        entry(
            "level is a tuple",
            parse_orderbook,
            {"orderbook_fp": {"yes_dollars": [("0.3000", "1.00")], "no_dollars": []}},
            ReasonCode.TICK_OFF_GRID,
            **book,
        ),
        entry(
            "taker_book_side is unknown",
            parse_trade,
            dict(trade, taker_book_side="BID"),
            ReasonCode.TICK_OFF_GRID,
            ts_recv_ms=1,
        ),
        entry(
            "count of 1e999998",
            parse_trade,
            dict(trade, count_fp="1e999998"),
            ReasonCode.TICK_OFF_GRID,
            ts_recv_ms=1,
        ),
        entry(
            "settlement value of 1.5000",
            parse_resolution,
            dict(settled, settlement_value_dollars="1.5000"),
            ReasonCode.TICK_OFF_GRID,
            ts_recv_ms=1,
        ),
        entry(
            "end_period_ts is a string",
            parse_candlestick,
            {"end_period_ts": "1796757087"},
            ReasonCode.TICK_OFF_GRID,
            market_id="KXQA-1",
        ),
    ]


@pytest.mark.parametrize(("parser", "payload", "reason", "kwargs"), malformed_cases())
def test_every_malformed_but_mapping_payload_is_refused_rather_than_raised(
    parser: Callable[..., Any], payload: Any, reason: ReasonCode, kwargs: dict[str, Any]
) -> None:
    try:
        result = parser(payload, **kwargs)
    except Exception as exc:
        raise AssertionError(f"{parser.__name__} raised {type(exc).__name__}: {exc}") from None
    assert isinstance(result, Refusal), f"expected a Refusal, got {result!r}"
    assert result.reason is reason, f"{result.reason} instead of {reason} ({result.detail})"


def test_parse_resolution_separates_not_resolved_from_a_scalar_result() -> None:
    settled = fixture("market_settled.json")["markets"][0]

    for not_yet in ("", None):
        assert parse_resolution(dict(settled, result=not_yet), ts_recv_ms=1) is None

    for scalar in ("scalar", "0.5", "YES"):
        refused = parse_resolution(dict(settled, result=scalar), ts_recv_ms=1)
        assert isinstance(refused, Refusal), f"result={scalar!r} returned {refused!r}"
        assert refused.reason is ReasonCode.SETTLEMENT_DIVERGENCE


def test_every_venue_count_becomes_micros_and_never_hundredths() -> None:
    assert parse_count_micros("13.00") == 1_300
    assert contract_qty_micros("13.00") == 13_000_000
    hundredths = parse_count_micros("13.00")
    assert isinstance(hundredths, int) and hundredths * 10_000 == 13_000_000

    book = fixture("orderbook_depth_3.json")
    view = parse_orderbook(book, market_id="KXQA-1", ts_recv_ms=1)
    assert isinstance(view, BookView)
    top = book["orderbook_fp"]["yes_dollars"][-1]
    assert view.levels_bid[0].qty_micros == contract_qty_micros(top[1]) == 2_445_000_000
    assert view.levels_bid[0].qty_micros != parse_count_micros(top[1]) == 244_500

    trade = fixture("trades_page.json")["trades"][1]
    parsed_trade = parse_trade(trade, ts_recv_ms=1)
    assert isinstance(parsed_trade, Trade)
    assert parsed_trade.qty_micros == contract_qty_micros(trade["count_fp"])
    assert parsed_trade.qty_micros != parse_count_micros(trade["count_fp"])

    candle = fixture("candlesticks_window.json")["candlesticks"][1]
    parsed_candle = parse_candlestick(candle, market_id="KXQA-1")
    assert not isinstance(parsed_candle, Refusal)
    assert parsed_candle.volume_micros == contract_qty_micros(candle["volume_fp"]) == 4_000_000
    assert parsed_candle.open_interest_micros == contract_qty_micros(candle["open_interest_fp"])


def settings_with(**overrides: Any) -> Settings:
    return Settings.model_validate({**settings.model_dump(), **overrides})


def test_a_lane_sum_exactly_at_the_tier_is_accepted_and_one_over_names_every_field() -> None:
    accepted = settings_with(
        kalshi_tier_tokens_per_s=200,
        kalshi_tier_tokens_per_s_capture=120,
        kalshi_tier_tokens_per_s_rest=40,
        kalshi_tier_tokens_per_s_backfill=40,
    )
    assert accepted.kalshi_tier_tokens_per_s_capture == 120

    with pytest.raises(ValueError) as refused:
        settings_with(kalshi_tier_tokens_per_s=199)
    message = str(refused.value)
    for field in (
        "kalshi_tier_tokens_per_s_capture",
        "kalshi_tier_tokens_per_s_rest",
        "kalshi_tier_tokens_per_s_backfill",
        "kalshi_tier_tokens_per_s",
    ):
        assert field in message, f"the operator cannot see {field} in: {message}"
    assert "200" in message and "199" in message


async def _signed_path(base_url: str, *, signer: Signer | None = None) -> str:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={})

    mock = httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url=base_url)
    client = KalshiClient(base_url, CountingBudget(), FakeClock(), signer=signer, client=mock)
    try:
        await client.get(ENDPOINT_COSTS)
    finally:
        await mock.aclose()
    return seen[-1].url.path


def test_the_api_url_cannot_be_configured_without_the_prefix_every_signature_covers() -> None:
    signer = Signer("qa", ed25519.Ed25519PrivateKey.generate(), FakeClock(now=1.0))

    prefixed = asyncio.run(_signed_path(BASE_URL, signer=signer))
    assert prefixed == "/trade-api/v2/account/endpoint_costs"

    prefixless = asyncio.run(_signed_path("https://api.elections.kalshi.com", signer=signer))
    assert prefixless == "/account/endpoint_costs", prefixless
    assert presign_string(TS_MS, "GET", prefixless) == "1700000000000GET/account/endpoint_costs"


def test_shared_client_never_hands_back_a_client_it_has_closed() -> None:

    async def run() -> None:
        first = shared_client(base_url=QA_BASE)
        await first.aclose()
        second = shared_client(base_url=QA_BASE)
        try:
            try:
                await second.get(QA_BASE)
            except RuntimeError as exc:
                raise AssertionError(
                    "shared_client handed back the closed client "
                    f"(same object: {second is first}): {exc}"
                ) from None
            except httpx.ConnectError:
                return
        finally:
            await close_shared_client()

    asyncio.run(run())


def test_a_client_exposes_no_per_caller_close_and_a_sibling_survives_abandonment() -> None:
    first = KalshiClient(QA_BASE, CountingBudget(), FakeClock())
    second = KalshiClient(QA_BASE, CountingBudget(), FakeClock())
    assert first._client is second._client, "one pool per process is the design (P6-D9)"
    for name in ("close", "aclose"):
        assert not hasattr(first, name), f"KalshiClient.{name}() can close a sibling's pool"
    pool = first._client
    del first

    async def run() -> None:
        try:
            assert not pool.is_closed, "abandoning one client closed the shared pool"
            assert shared_client(base_url=QA_BASE) is pool, "the live pool was replaced, not reused"
            try:
                result = await asyncio.wait_for(second.get(ENDPOINT_COSTS), timeout=HANG_BOUND_S)
            except RuntimeError as exc:
                raise AssertionError(
                    f"the pool was closed under the sibling client: {exc}"
                ) from None
            except (httpx.HTTPError, TimeoutError):
                return
            assert isinstance(result, KalshiResponse), result
        finally:
            await close_shared_client()

    asyncio.run(run())


def test_decode_error_reads_both_shapes_and_ignores_a_code_in_a_success_body() -> None:
    assert decode_error(b'{"code":"bad_request","message":"m"}', 400) == ("bad_request", "m")
    assert decode_error(fixture_bytes("error_401_bogus_key.json"), 401)[0] == "authentication_error"
    assert decode_error(b'{"code":"boom","message":"stray"}', 200) == (None, None)
    assert decode_error(b'["code","boom"]', 500) == (None, None)
    assert decode_error(b"\xff\xfe not utf-8", 503) == (None, None)


def test_finding_1_a_real_mapping_implementation_parses_and_a_non_mapping_is_refused() -> None:
    market = fixture("markets_limit_1.json")["markets"][0]
    for mapping in (types.MappingProxyType(market), dict(market), UserDict(market)):
        parsed = parse_market(mapping, ts_recv_ms=1)
        assert isinstance(parsed, MarketVersion), f"{type(mapping).__name__} -> {parsed!r}"

    not_objects: tuple[object, ...] = (b'{"ticker":"K"}', bytearray(b"x"), 0, False, 1.5)
    for payload in (*not_objects, frozenset()):
        parser: Callable[..., Any] = parse_market
        refused = parser(payload, ts_recv_ms=1)
        assert isinstance(refused, Refusal), f"{payload!r} returned {refused!r}"
        assert refused.reason is ReasonCode.TICK_OFF_GRID
        assert type(payload).__name__ in refused.detail, refused.detail


def respond_once(
    status: int, body: bytes, headers: dict[str, str]
) -> Callable[[httpx.Request], httpx.Response]:
    return lambda _request: httpx.Response(status, content=body, headers=headers)


def test_finding_2_and_7_no_status_loses_its_meaning_whatever_the_body_is() -> None:
    cases = [
        (429, b'["rate_limited"]', {}),
        (429, b"", {"Retry-After": "7"}),
        (500, b"null", {}),
        (302, b"", {"Location": REDIRECT_LOCATION}),
        (200, b"<html>maintenance</html>", {}),
    ]
    for status, body, headers in cases:
        result, _charges, requests, escaped = probe(respond_once(status, body, headers))
        assert escaped == [], escaped
        assert isinstance(result, KalshiResponse), f"{status} {body!r} -> {type(result).__name__}"
        assert result.status == status
        assert result.raw == body
        assert result.payload == {}, f"a non-object body became {result.payload!r}"
        for name, value in headers.items():
            assert result.headers[name.lower()] == value, f"a {status} lost its {name} header"
        assert len(requests) >= 1


def test_finding_3_a_closed_entry_is_replaced_twice_and_an_injected_one_is_never_cached() -> None:

    async def run() -> tuple[bool, bool, bool, bool, bool]:
        first = shared_client(base_url=QA_BASE)
        await first.aclose()
        second = shared_client(base_url=QA_BASE)
        await second.aclose()
        third = shared_client(base_url=QA_BASE)
        injected = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _request: httpx.Response(200, json={}))
        )
        try:
            returned = shared_client(base_url=QA_BASE, client=injected) is injected
            cached = shared_client(base_url=QA_BASE)
            answer = (
                second is not first,
                third is not first and third is not second,
                not third.is_closed,
                returned,
                cached is not injected,
            )
        finally:
            await injected.aclose()
            await close_shared_client()
        return answer

    replaced_once, replaced_twice, open_after, injected_returned, injected_uncached = asyncio.run(
        run()
    )
    assert replaced_once, "the closed cache entry was handed back"
    assert replaced_twice, "the replacement of a closed entry was itself stale"
    assert open_after, "a closed client was handed out"
    assert injected_returned, "an injected client was not returned unchanged"
    assert injected_uncached, "an injected client was cached for the next caller"


def test_finding_4_the_prefix_is_required_and_one_trailing_slash_is_normalised() -> None:
    assert settings_with(kalshi_api_url=f"{BASE_URL}/").kalshi_api_url == BASE_URL
    for wrong in (
        "https://api.elections.kalshi.com",
        "https://api.elections.kalshi.com/trade-api",
        "https://api.elections.kalshi.com/xtrade-api/v2",
        f"{BASE_URL}?x=1",
        "https://api.elections.kalshi.com/TRADE-API/V2",
    ):
        with pytest.raises(ValueError, match="INVALID_API_KEY_SIGNATURE"):
            settings_with(kalshi_api_url=wrong)


def test_finding_4_partial_fixed_a_prefix_with_no_scheme_or_host_is_refused_at_import() -> None:
    for value in (
        " /trade-api/v2",
        "trade-api/v2",
        "/trade-api/v2",
        "https:///trade-api/v2",
        f"{BASE_URL}?env=prod",
        "ftp://api.elections.kalshi.com/trade-api/v2",
    ):
        with pytest.raises(ValidationError) as refused:
            settings_with(kalshi_api_url=value)
        message = str(refused.value)
        assert "kalshi_api_url" in message, f"the operator cannot see the field in: {message}"
        assert "INVALID_API_KEY_SIGNATURE" in message, message

    expected = "/trade-api/v2/account/endpoint_costs"
    assert asyncio.run(_signed_path(BASE_URL)) == expected
    for neighbour in (
        "HTTPS://api.elections.kalshi.com/trade-api/v2",
        "https://api.elections.kalshi.com:443/trade-api/v2",
        f"{BASE_URL}//",
    ):
        accepted = settings_with(kalshi_api_url=neighbour).kalshi_api_url
        assert asyncio.run(_signed_path(accepted)) == expected, neighbour


def test_finding_5_every_route_changing_path_value_is_refused_before_a_request() -> None:
    for value in (
        "..",
        ".",
        "",
        "%2e%2e",
        "%2E%2E",
        "..%2f",
        "/",
        "//evil.example.test",
        "a/b",
        "a b",
        "\t",
        "a?x=1",
        "a#f",
        "a\\b",
        "a\x00b",
    ):
        with pytest.raises(ValueError):
            format_path(MARKET_ORDERBOOK, ticker=value)
    assert format_path(MARKET_ORDERBOOK, ticker="KXQA-1") == "/markets/KXQA-1/orderbook"


def test_finding_6_public_get_is_unsigned_by_default_and_signing_fails_closed() -> None:
    key = ed25519.Ed25519PrivateKey.generate()
    signer = Signer("qa-key-id", key, FakeClock(now=1_700_000_000.0))

    for extra in (None, False):
        result, _charges, seen, escaped = probe(
            lambda _request: httpx.Response(200, json={"markets": []}),
            MARKETS,
            signer=signer,
            query={"limit": 1},
            authenticated=extra,
        )
        assert escaped == [], escaped
        assert isinstance(result, KalshiResponse)
        carried = [name for name in seen[0].headers if name.lower().startswith("kalshi")]
        assert carried == [], f"a public GET carried {carried} without the caller asking"

    signed, _charges, seen, escaped = probe(
        lambda _request: httpx.Response(200, json={"markets": []}),
        MARKETS,
        signer=signer,
        query={"limit": 1},
        authenticated=True,
    )
    assert escaped == [], escaped
    assert isinstance(signed, KalshiResponse)
    headers = seen[0].headers
    assert seen[0].url.path == "/trade-api/v2/markets", seen[0].url.path
    message = f"{headers[ACCESS_TIMESTAMP_HEADER]}GET{seen[0].url.path}".encode()
    key.public_key().verify(base64.b64decode(headers[ACCESS_SIGNATURE_HEADER]), message)
    assert headers[ACCESS_KEY_HEADER] == "qa-key-id"

    _result, _charges, unsent, refused = probe(
        lambda _request: httpx.Response(200, json={}),
        MARKETS,
        query={"limit": 1},
        authenticated=True,
    )
    assert unsent == [], f"an unsigned request went out for an authenticated call: {unsent}"
    assert len(refused) == 1 and isinstance(refused[0], ValueError), refused
