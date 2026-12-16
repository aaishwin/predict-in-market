import importlib
import json
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from pme.contracts import (
    BookStatus,
    BookView,
    Comparator,
    GroupRole,
    MarketStatus,
    MarketVersion,
    QtyBasis,
    ReasonCode,
    Refusal,
    Resolution,
    Trade,
)
from pme.venues.kalshi.parse import (
    Candle,
    KalshiEvent,
    contract_qty_micros,
    kalshi_status,
    parse_candlestick,
    parse_event,
    parse_market,
    parse_orderbook,
    parse_resolution,
    parse_trade,
)
from pme.venues.kalshi.parse_market import read_strike

FIXTURES = Path(__file__).parent / "fixtures"
_OPENED: set[str] = set()


def fixture(name: str) -> Any:
    _OPENED.add(name)
    return json.loads((FIXTURES / name).read_text())


def micros(text: str) -> int:
    return int(Decimal(text) * 1_000_000)


def test_a_fp_count_becomes_canonical_micros_and_an_unsigned_field_refuses_a_negative() -> None:
    assert contract_qty_micros("13.00") == 13_000_000
    assert contract_qty_micros("0.52") == 520_000
    assert isinstance(contract_qty_micros("not a number"), Refusal)
    negative = contract_qty_micros("-1.00")
    assert isinstance(negative, Refusal)
    assert negative.reason is ReasonCode.TICK_OFF_GRID
    assert contract_qty_micros("13.00") != 1_300


def test_every_vendor_status_maps_to_four_and_an_unknown_string_is_refused() -> None:
    for raw in ("initialized", "inactive", "closed", "disputed", "amended"):
        mapped = kalshi_status(raw)
        assert isinstance(mapped, MarketStatus), raw
        assert mapped is MarketStatus.CLOSED, raw
    assert kalshi_status("active") is MarketStatus.ACTIVE
    for raw in ("determined", "finalized"):
        assert kalshi_status(raw) is MarketStatus.RESOLVED, raw
    unknown = kalshi_status("scalar_settled")
    assert isinstance(unknown, Refusal)
    assert unknown.reason is ReasonCode.MARKET_CLOSED
    assert "scalar_settled" in unknown.detail


def test_a_multi_band_market_carries_its_bands_and_the_tick_depends_on_the_price() -> None:
    payload = fixture("markets_limit_1.json")["markets"][0]
    version = parse_market(payload, ts_recv_ms=1_796_843_488_001)
    assert isinstance(version, MarketVersion)

    bands = payload["price_ranges"]
    assert len(version.tick_ranges) == 3 == len(bands)
    assert [
        (band.start_micros, band.end_micros, band.step_micros) for band in version.tick_ranges
    ] == [(micros(band["start"]), micros(band["end"]), micros(band["step"])) for band in bands]

    steps = [micros(band["step"]) for band in bands]
    assert version.tick_micros == min(steps) == 100
    for band in bands:
        inside = (micros(band["start"]) + micros(band["end"])) // 2
        assert version.tick_at(inside) == micros(band["step"]), band
    assert version.tick_at(500_000) == 1_000 != version.tick_micros
    assert version.tick_at(1_000_000) == micros(bands[-1]["step"])

    assert version.venue == "kalshi"
    assert version.venue_market_id == payload["ticker"]
    assert version.venue_status_raw == payload["status"] == "active"
    assert version.market_status is MarketStatus.ACTIVE
    assert payload["mve_collection_ticker"]
    assert version.group_role is GroupRole.MEMBER
    assert version.comparator is Comparator.EQ
    assert version.threshold_micros is None
    assert version.time_basis == "instant"
    assert [outcome.label for outcome in version.outcomes] == ["YES", "NO"]


def test_a_single_band_market_is_whole_and_takes_its_scalar_from_the_one_step() -> None:
    payload = fixture("market_single_band.json")["market"]
    version = parse_market(payload, ts_recv_ms=1_796_843_488_297)
    assert isinstance(version, MarketVersion)

    band = payload["price_ranges"][0]
    assert len(version.tick_ranges) == 1
    assert version.tick_micros == micros(band["step"]) == 10_000
    assert version.tick_at(500_000) == version.tick_micros
    assert version.group_role is GroupRole.WHOLE
    assert payload["strike_type"] == "structured"
    assert version.comparator is Comparator.EQ
    assert version.threshold_micros is None
    assert version.rules_primary == payload["rules_primary"]


def test_a_non_binary_market_and_a_market_with_no_bands_are_refused() -> None:
    market = fixture("markets_limit_1.json")["markets"][0]

    scalar = dict(market, market_type="scalar")
    scalar_refusal = parse_market(scalar, ts_recv_ms=1)
    assert isinstance(scalar_refusal, Refusal)
    assert scalar_refusal.reason is ReasonCode.SCALAR_OR_COMBO

    bandless = {key: value for key, value in market.items() if key != "price_ranges"}
    bandless_refusal = parse_market(bandless, ts_recv_ms=1)
    assert isinstance(bandless_refusal, Refusal)
    assert bandless_refusal.reason is ReasonCode.TICK_UNKNOWN


def test_the_book_best_bid_is_the_last_ascending_yes_level_and_the_ask_is_derived() -> None:
    payload = fixture("orderbook_depth_3.json")
    view = parse_orderbook(payload, market_id="KXNCAAMBGAME-26DEC09WSUWEB-WEB", ts_recv_ms=1)
    assert isinstance(view, BookView)
    assert view.status is BookStatus.LIVE
    assert view.crossed is False

    yes = payload["orderbook_fp"]["yes_dollars"]
    no = payload["orderbook_fp"]["no_dollars"]
    assert view.best_bid == micros(yes[-1][0]) == 300_000
    assert view.best_ask == 1_000_000 - micros(no[-1][0]) == 310_000

    assert [(level.price_micros, level.qty_micros) for level in view.levels_bid] == [
        (micros(price), micros(count)) for price, count in reversed(yes)
    ]
    assert [(level.price_micros, level.qty_micros) for level in view.levels_ask] == [
        (1_000_000 - micros(price), micros(count)) for price, count in reversed(no)
    ]
    assert {level.qty_basis for level in view.levels_bid + view.levels_ask} == {QtyBasis.CONTRACT}
    assert view.ts_recv_ms == 1
    assert view.age_ms is None


def test_an_empty_side_stays_empty_and_reads_incomplete_never_a_zero_price() -> None:
    payload = fixture("orderbook_depth_3.json")
    book = payload["orderbook_fp"]
    with_empty_bid = {"orderbook_fp": {**book, "yes_dollars": []}}

    view = parse_orderbook(with_empty_bid, market_id="KXEMPTY", ts_recv_ms=1)
    assert isinstance(view, BookView)
    assert view.levels_bid == ()
    assert view.best_bid is None
    assert view.best_bid != 0
    assert view.status is BookStatus.INCOMPLETE
    assert view.reason is ReasonCode.MISSING_SIDE
    assert view.crossed is False


def test_a_zero_size_level_is_absent_and_never_becomes_a_best_price() -> None:
    book = fixture("orderbook_depth_3.json")["orderbook_fp"]
    yes = [[price, count] for price, count in book["yes_dollars"]]
    no = [[price, count] for price, count in book["no_dollars"]]
    yes[-1][1] = "0.00"
    no[-1][1] = "0.00"

    view = parse_orderbook(
        {"orderbook_fp": {"yes_dollars": yes, "no_dollars": no}}, market_id="KXZERO", ts_recv_ms=1
    )
    assert isinstance(view, BookView)
    assert [(level.price_micros, level.qty_micros) for level in view.levels_bid] == [
        (micros(price), micros(count)) for price, count in reversed(yes[:-1])
    ]
    assert [(level.price_micros, level.qty_micros) for level in view.levels_ask] == [
        (1_000_000 - micros(price), micros(count)) for price, count in reversed(no[:-1])
    ]
    assert view.best_bid == micros(yes[-2][0])
    assert view.best_ask == 1_000_000 - micros(no[-2][0])
    assert 0 not in {level.qty_micros for level in view.levels_bid + view.levels_ask}
    assert view.status is BookStatus.LIVE

    all_zero = {
        "orderbook_fp": {
            "yes_dollars": [["0.3000", "0.00"]],
            "no_dollars": [["0.6900", "0.00"]],
        }
    }
    drained = parse_orderbook(all_zero, market_id="KXZERO", ts_recv_ms=1)
    assert isinstance(drained, BookView)
    assert drained.levels_bid == () == drained.levels_ask
    assert drained.best_bid is None
    assert drained.best_ask is None
    assert drained.status is BookStatus.INCOMPLETE
    assert drained.reason is ReasonCode.MISSING_SIDE


def test_a_batch_book_parses_per_ticker_and_an_absent_book_is_refused() -> None:
    batch = fixture("orderbooks_batch.json")["orderbooks"]
    parsed = [
        parse_orderbook(entry, market_id=f"batch-{index}", ts_recv_ms=1)
        for index, entry in enumerate(batch)
    ]
    assert len(parsed) == 2
    for view in parsed:
        assert isinstance(view, BookView)

    absent = parse_orderbook({"orderbook": {}}, market_id="KXNOBOOK", ts_recv_ms=1)
    assert isinstance(absent, Refusal)
    assert absent.reason is ReasonCode.NO_BOOK


def test_events_keep_the_two_mecnet_facts_and_the_series_ticker_by_name() -> None:
    payload = fixture("events_page.json")["events"]
    events = [parse_event(event, ts_recv_ms=1) for event in payload]
    assert len(events) == 3
    for event in events:
        assert isinstance(event, KalshiEvent)

    elon, nato, pope = (events[0], events[1], events[2])
    assert isinstance(elon, KalshiEvent)
    assert isinstance(nato, KalshiEvent)
    assert isinstance(pope, KalshiEvent)
    assert elon.event_ticker == "KXELONMARS-99"
    assert elon.mutually_exclusive is False
    assert elon.collateral_return_type == ""
    assert elon.series_ticker == "KXELONMARS"
    assert nato.event_ticker == "KXNEXTNATOSECGEN-99"
    assert nato.mutually_exclusive is True
    assert nato.collateral_return_type == "MECNET"
    assert nato.series_ticker == "KXNEXTNATOSECGEN"
    assert pope.mutually_exclusive is True

    detail = parse_event(fixture("event_mecnet.json")["event"], ts_recv_ms=1)
    assert detail == nato


def test_a_trade_reads_its_direction_from_the_resting_side_and_price_from_its_own_side() -> None:
    payload = fixture("trades_page.json")["trades"]
    trades = [parse_trade(trade, ts_recv_ms=1_796_843_489_382) for trade in payload]
    assert len(trades) == 5
    for trade in trades:
        assert isinstance(trade, Trade)

    source = payload[1]
    trade = trades[1]
    assert isinstance(trade, Trade)
    assert source["taker_side"] == "yes"
    assert source["taker_book_side"] == "bid"
    assert trade.taker_side == "sell"
    assert trade.outcome_index == 0
    assert trade.price_micros == micros(source["yes_price_dollars"]) == 100_000
    assert trade.qty_micros == micros(source["count_fp"]) == 9_400_000
    assert trade.venue_trade_id == source["trade_id"]
    assert trade.market_id == source["ticker"]
    assert trade.qty_basis is QtyBasis.CONTRACT
    assert trade.ts_recv_ms == 1_796_843_489_382
    assert trade.ts_exchange_ms is not None

    first = trades[0]
    assert isinstance(first, Trade)
    assert first.outcome_index == 1
    assert first.taker_side == "buy"
    assert first.price_micros == micros(payload[0]["no_price_dollars"])


def test_a_candle_with_no_close_is_none_and_one_with_a_close_is_its_exact_micros() -> None:
    payload = fixture("candlesticks_window.json")["candlesticks"]
    ticker = "KXNCAAMBGAME-26DEC09WSUWEB-WEB"
    parsed = [parse_candlestick(candle, market_id=ticker) for candle in payload]
    assert len(parsed) == 24 == len(payload)
    candles: list[Candle] = []
    for candle in parsed:
        assert isinstance(candle, Candle)
        candles.append(candle)

    close_less = [
        index for index, candle in enumerate(candles) if candle.price_close_micros is None
    ]
    assert close_less == [
        index for index, candle in enumerate(payload) if "close_dollars" not in candle["price"]
    ]
    assert close_less, "the capture must contain a candle with no close for this to prove"
    for index in close_less:
        assert "previous_dollars" in payload[index]["price"]
        assert candles[index].volume_micros == 0
        assert candles[index].price_close_micros != 0

    closed = payload[1]
    second = candles[1]
    assert closed["price"]["close_dollars"] == "0.2700"
    assert second.price_close_micros == micros(closed["price"]["close_dollars"]) == 270_000
    assert second.yes_bid_close_micros == micros(closed["yes_bid"]["close_dollars"])
    assert second.yes_ask_close_micros == micros(closed["yes_ask"]["close_dollars"])
    assert second.volume_micros == micros(closed["volume_fp"]) == 4_000_000
    assert second.open_interest_micros == micros(closed["open_interest_fp"])
    assert second.end_period_ms == closed["end_period_ts"] * 1_000


def test_a_settled_market_resolves_and_an_unsettled_one_is_an_absence_not_a_refusal() -> None:
    market = fixture("market_settled.json")["markets"][0]
    resolution = parse_resolution(market, ts_recv_ms=1_796_843_488_633)
    assert isinstance(resolution, Resolution)
    assert resolution.payouts_micro_usdc == (0, 1_000_000)
    assert resolution.symmetric_payout is False
    assert resolution.status == "finalized" == market["status"]
    assert resolution.market_id == market["ticker"]
    assert resolution.settlement_value_micros == micros(market["settlement_value_dollars"]) == 0
    assert resolution.observed_at_ms == 1_796_843_488_633
    assert resolution.resolution_source is None

    for not_yet in ("", None):
        assert parse_resolution(dict(market, result=not_yet), ts_recv_ms=1) is None

    scalar = dict(market, result="scalar")
    refused = parse_resolution(scalar, ts_recv_ms=1)
    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.SETTLEMENT_DIVERGENCE


def test_the_error_fixture_documents_the_401_the_client_decodes() -> None:
    body = fixture("error_401_bogus_key.json")
    assert body["error"]["code"] == "authentication_error"


def test_the_endpoint_cost_capture_holds_the_documented_default() -> None:
    body = fixture("endpoint_costs.json")
    assert body["default_cost"] == 10


PARSERS: list[tuple[str, Callable[..., Any], dict[str, Any]]] = [
    ("parse_market", parse_market, {"ts_recv_ms": 1}),
    ("parse_event", parse_event, {"ts_recv_ms": 1}),
    ("parse_trade", parse_trade, {"ts_recv_ms": 1}),
    ("parse_resolution", parse_resolution, {"ts_recv_ms": 1}),
    ("parse_orderbook", parse_orderbook, {"market_id": "KXQA-1", "ts_recv_ms": 1}),
    ("parse_candlestick", parse_candlestick, {"market_id": "KXQA-1"}),
]


@pytest.mark.parametrize(("name", "parser", "kwargs"), PARSERS)
@pytest.mark.parametrize("payload", [None, [], (), "x", 7, {}, [{}]])
def test_every_parser_refuses_a_payload_that_is_not_a_non_empty_object(
    name: str, parser: Callable[..., Any], kwargs: dict[str, Any], payload: object
) -> None:
    result = parser(payload, **kwargs)
    assert isinstance(result, Refusal), f"{name}({payload!r}) returned {result!r}"
    assert result.reason is ReasonCode.TICK_OFF_GRID
    assert type(payload).__name__ in result.detail, result.detail


def test_every_captured_fixture_is_consumed_and_named_in_provenance() -> None:
    on_disk = {path.name for path in FIXTURES.glob("*.json")}
    assert on_disk == _OPENED
    provenance = (FIXTURES / "_provenance.yaml").read_text()
    for name in sorted(on_disk):
        assert name in provenance, f"{name} is on disk but not in _provenance.yaml"


HUGE_TEXT = "9" * 10_000
DETAIL_BOUND_CHARS = 120


def market_dict(**overrides: Any) -> dict[str, Any]:
    return dict(fixture("markets_limit_1.json")["markets"][0], **overrides)


def event_dict(**overrides: Any) -> dict[str, Any]:
    return dict(fixture("event_mecnet.json")["event"], **overrides)


def trade_dict(**overrides: Any) -> dict[str, Any]:
    return dict(fixture("trades_page.json")["trades"][1], **overrides)


def bounded_refusal(result: object, *, forbidden: str) -> Refusal:
    assert isinstance(result, Refusal), f"expected a Refusal, got {type(result).__name__}"
    assert len(result.detail) < DETAIL_BOUND_CHARS, (
        f"the refusal detail is {len(result.detail)} chars, so it embeds the payload"
    )
    assert forbidden not in result.detail, "the refusal detail carries the raw value"
    return result


def test_a_huge_timestamp_string_refuses_with_a_bounded_detail() -> None:
    event = event_dict(last_updated_ts=HUGE_TEXT)

    result = parse_event(event, ts_recv_ms=1)

    refused = bounded_refusal(result, forbidden=HUGE_TEXT)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == "timestamp is not ISO 8601"


def test_a_structured_timestamp_names_its_type_and_never_the_value() -> None:
    event = event_dict(last_updated_ts={"raw": HUGE_TEXT})

    result = parse_event(event, ts_recv_ms=1)

    refused = bounded_refusal(result, forbidden=HUGE_TEXT)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == "timestamp is a dict, not a string"


REQUIRED_TEXT_CASES = [
    pytest.param(
        parse_market,
        lambda: market_dict(ticker={"raw": HUGE_TEXT}),
        "ticker",
        {"ts_recv_ms": 1},
        id="market-ticker",
    ),
    pytest.param(
        parse_market,
        lambda: market_dict(status={"raw": HUGE_TEXT}),
        "status",
        {"ts_recv_ms": 1},
        id="market-status",
    ),
    pytest.param(
        parse_event,
        lambda: event_dict(event_ticker={"raw": HUGE_TEXT}),
        "event_ticker",
        {"ts_recv_ms": 1},
        id="event-ticker",
    ),
    pytest.param(
        parse_trade,
        lambda: trade_dict(ticker={"raw": HUGE_TEXT}),
        "ticker",
        {"ts_recv_ms": 1},
        id="trade-ticker",
    ),
    pytest.param(
        parse_trade,
        lambda: trade_dict(trade_id={"raw": HUGE_TEXT}),
        "trade_id",
        {"ts_recv_ms": 1},
        id="trade-id",
    ),
]


@pytest.mark.parametrize(("parser", "make_payload", "field", "kwargs"), REQUIRED_TEXT_CASES)
def test_a_structured_field_where_text_is_required_names_the_field_not_the_value(
    parser: Callable[..., Any],
    make_payload: Callable[[], Any],
    field: str,
    kwargs: dict[str, Any],
) -> None:
    result = parser(make_payload(), **kwargs)

    refused = bounded_refusal(result, forbidden=HUGE_TEXT)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == f"{field} is absent, empty or not a string"


def test_a_structured_price_names_the_field_and_type_and_never_the_value() -> None:
    trade = trade_dict(yes_price_dollars={"raw": HUGE_TEXT})

    result = parse_trade(trade, ts_recv_ms=1)

    refused = bounded_refusal(result, forbidden=HUGE_TEXT)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == "yes_price_dollars is a dict, not a price string"


def test_a_structured_count_names_the_field_and_type_and_never_the_value() -> None:
    trade = trade_dict(count_fp={"raw": HUGE_TEXT})

    result = parse_trade(trade, ts_recv_ms=1)

    refused = bounded_refusal(result, forbidden=HUGE_TEXT)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == "count_fp is a dict, not a count string"


def test_a_structured_orderbook_price_and_count_name_their_fields() -> None:
    priced = parse_orderbook(
        {"orderbook_fp": {"yes_dollars": [[{"raw": HUGE_TEXT}, "1.00"]], "no_dollars": []}},
        market_id="KXQA-1",
        ts_recv_ms=1,
    )
    counted = parse_orderbook(
        {"orderbook_fp": {"yes_dollars": [["0.5000", {"raw": HUGE_TEXT}]], "no_dollars": []}},
        market_id="KXQA-1",
        ts_recv_ms=1,
    )

    price_refusal = bounded_refusal(priced, forbidden=HUGE_TEXT)
    count_refusal = bounded_refusal(counted, forbidden=HUGE_TEXT)
    assert price_refusal.detail == "yes_dollars price is a dict, not a price string"
    assert count_refusal.detail == "yes_dollars count is a dict, not a count string"


def test_a_huge_price_string_refuses_with_a_bounded_detail() -> None:
    book = {"orderbook_fp": {"yes_dollars": [[HUGE_TEXT, "1.00"]], "no_dollars": []}}

    result = parse_orderbook(book, market_id="KXQA-1", ts_recv_ms=1)

    refused = bounded_refusal(result, forbidden=HUGE_TEXT)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert "10000" in refused.detail and "64" in refused.detail


def test_a_huge_count_string_refuses_with_a_bounded_detail() -> None:
    trade = trade_dict(count_fp=HUGE_TEXT)

    result = parse_trade(trade, ts_recv_ms=1)

    refused = bounded_refusal(result, forbidden=HUGE_TEXT)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert "10000" in refused.detail and "64" in refused.detail


EXPECTED_PUBLIC_EXPORTS = [
    "Candle",
    "KalshiEvent",
    "KalshiStatus",
    "contract_qty_micros",
    "kalshi_status",
    "parse_candlestick",
    "parse_event",
    "parse_market",
    "parse_orderbook",
    "parse_resolution",
    "parse_trade",
]

FACADE_OWNERS = {
    "pme.venues.kalshi.parse_book": ["parse_orderbook"],
    "pme.venues.kalshi.parse_fields": ["contract_qty_micros"],
    "pme.venues.kalshi.parse_market": ["KalshiStatus", "kalshi_status", "parse_market"],
    "pme.venues.kalshi.parse_records": [
        "Candle",
        "KalshiEvent",
        "parse_candlestick",
        "parse_event",
        "parse_resolution",
        "parse_trade",
    ],
}


def test_the_parse_facade_keeps_its_eleven_name_export_list() -> None:
    facade = importlib.import_module("pme.venues.kalshi.parse")

    assert len(facade.__all__) == 11
    assert sorted(facade.__all__) == EXPECTED_PUBLIC_EXPORTS
    assert [name for name in facade.__all__ if not hasattr(facade, name)] == []


def test_every_facade_name_resolves_to_the_implementation_object() -> None:
    facade = importlib.import_module("pme.venues.kalshi.parse")
    owned: set[str] = set()
    for module_name, names in FACADE_OWNERS.items():
        module = importlib.import_module(module_name)
        for name in names:
            assert getattr(facade, name) is getattr(module, name), name
            owned.add(name)

    assert owned == set(facade.__all__)


@pytest.mark.parametrize(
    ("raw", "detail"),
    [
        (None, "unrecognised venue status None; the lifecycle is unknown"),
        ("", "unrecognised venue status ''; the lifecycle is unknown"),
        ("   ", "unrecognised venue status '   '; the lifecycle is unknown"),
    ],
)
def test_kalshi_status_refuses_blank_and_none_without_a_nearest_status_hint(
    raw: object, detail: str
) -> None:
    refused = kalshi_status(raw)  # type: ignore[arg-type]

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.MARKET_CLOSED
    assert refused.detail == detail
    assert "nearest known status" not in refused.detail


def test_an_unknown_status_near_a_known_one_names_the_nearest_status() -> None:
    refused = kalshi_status("actve")

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.MARKET_CLOSED
    assert refused.detail == (
        "unrecognised venue status 'actve'; the lifecycle is unknown; nearest known status 'active'"
    )


def test_an_unknown_status_far_from_every_known_one_has_no_hint() -> None:
    refused = kalshi_status("ACTIVE")

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.MARKET_CLOSED
    assert refused.detail == "unrecognised venue status 'ACTIVE'; the lifecycle is unknown"


@pytest.mark.parametrize("raw", [5, 5.0, True])
def test_kalshi_status_refuses_a_truthy_non_string_without_reaching_rapidfuzz(
    raw: object,
) -> None:
    # Regression: kalshi_status passes raw to nearest_match, which only guarded `not value`.
    refused = kalshi_status(raw)  # type: ignore[arg-type]

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.MARKET_CLOSED
    assert "nearest known status" not in refused.detail


def market_with(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = fixture("market_single_band.json")["market"]
    payload.update(overrides)
    return payload


@pytest.mark.parametrize(
    ("overrides", "reason", "detail"),
    [
        (
            {"ticker": "", "market_type": "scalar"},
            ReasonCode.TICK_OFF_GRID,
            "ticker is absent, empty or not a string",
        ),
        (
            {"market_type": "scalar", "price_ranges": []},
            ReasonCode.SCALAR_OR_COMBO,
            "market_type 'scalar' is not binary",
        ),
        (
            {"price_ranges": [], "close_time": "not a date"},
            ReasonCode.TICK_UNKNOWN,
            "no price_ranges: an unknown tick must never default to 1 cent",
        ),
        (
            {"close_time": "not a date", "status": ""},
            ReasonCode.TICK_OFF_GRID,
            "timestamp is not ISO 8601",
        ),
        (
            {"status": "nonsense", "price_ranges": []},
            ReasonCode.TICK_UNKNOWN,
            "no price_ranges: an unknown tick must never default to 1 cent",
        ),
        (
            {"status": "nonsense", "rules_primary": 5},
            ReasonCode.MARKET_CLOSED,
            "unrecognised venue status 'nonsense'; the lifecycle is unknown",
        ),
    ],
)
def test_the_earliest_broken_market_field_wins_the_refusal(
    overrides: dict[str, Any], reason: ReasonCode, detail: str
) -> None:
    refused = parse_market(market_with(**overrides), ts_recv_ms=1)

    assert isinstance(refused, Refusal)
    assert refused.reason is reason
    assert refused.detail == detail


@pytest.mark.parametrize(
    ("band", "detail"),
    [
        ({"start": 5, "end": 5, "step": 5}, "price_ranges start is a int, not a price string"),
        (
            {"start": "0.0000", "end": 5, "step": 5},
            "price_ranges end is a int, not a price string",
        ),
        (
            {"start": "0.5", "end": "0.4", "step": 5},
            "price_ranges step is a int, not a price string",
        ),
        (
            {"start": "0.5", "end": "0.4", "step": "0.01"},
            "price_ranges band start=500000 end=400000 step=10000 names no price",
        ),
    ],
)
def test_a_band_checks_start_then_end_then_step_before_its_arithmetic(
    band: dict[str, Any], detail: str
) -> None:
    refused = parse_market(market_with(price_ranges=[band]), ts_recv_ms=1)

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == detail


def test_a_broken_band_ahead_of_a_broken_later_band_wins_the_tick_refusal() -> None:
    refused = parse_market(
        market_with(price_ranges=[{"start": "0.5", "end": "0.4", "step": "0.01"}, "x"]),
        ts_recv_ms=1,
    )

    assert isinstance(refused, Refusal)
    assert refused.detail == "price_ranges band start=500000 end=400000 step=10000 names no price"


def trade_with(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = fixture("trades_page.json")["trades"][0]
    payload.update(overrides)
    return payload


@pytest.mark.parametrize(
    ("overrides", "detail"),
    [
        ({"ticker": "", "taker_side": "maybe"}, "ticker is absent, empty or not a string"),
        (
            {"taker_side": "maybe", "taker_book_side": "sideways"},
            "taker_side 'maybe' is neither 'yes' nor 'no'",
        ),
        (
            {"taker_book_side": "sideways", "yes_price_dollars": "bad", "count_fp": "bad"},
            "taker_book_side 'sideways' is neither 'bid' nor 'ask'",
        ),
        (
            {"yes_price_dollars": "bad", "count_fp": "bad", "created_time": "x"},
            "not a decimal: 'bad'",
        ),
        ({"count_fp": "bad", "created_time": "x"}, "not a decimal: 'bad'"),
        ({"created_time": "x"}, "timestamp is not ISO 8601"),
    ],
)
def test_the_earliest_broken_trade_field_wins_the_refusal(
    overrides: dict[str, Any], detail: str
) -> None:
    refused = parse_trade(trade_with(**overrides), ts_recv_ms=1)

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == detail


def candle_with(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = fixture("candlesticks_window.json")["candlesticks"][0]
    payload.update(overrides)
    return payload


@pytest.mark.parametrize(
    ("overrides", "detail"),
    [
        ({"end_period_ts": "x", "volume_fp": "bad"}, "M: end_period_ts 'x' is not epoch seconds"),
        ({"volume_fp": "bad", "open_interest_fp": "bad"}, "not a decimal: 'bad'"),
        ({"open_interest_fp": "bad", "price": "bad"}, "not a decimal: 'bad'"),
        ({"price": "bad", "yes_bid": "bad"}, "candle price is not an OHLC object"),
        ({"yes_bid": "bad", "yes_ask": "bad"}, "candle yes_bid is not an OHLC object"),
        ({"yes_ask": "bad"}, "candle yes_ask is not an OHLC object"),
    ],
)
def test_the_earliest_broken_candle_field_wins_the_refusal(
    overrides: dict[str, Any], detail: str
) -> None:
    refused = parse_candlestick(candle_with(**overrides), market_id="M")

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == detail


def settled_with(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = fixture("market_settled.json")["markets"][0]
    payload.update(overrides)
    return payload


@pytest.mark.parametrize(
    ("overrides", "reason", "detail"),
    [
        (
            {"ticker": "", "status": "", "result": "maybe"},
            ReasonCode.TICK_OFF_GRID,
            "ticker is absent, empty or not a string",
        ),
        (
            {"status": "", "result": "maybe"},
            ReasonCode.TICK_OFF_GRID,
            "status is absent, empty or not a string",
        ),
        (
            {"result": "maybe", "settlement_value_dollars": "bad"},
            ReasonCode.SETTLEMENT_DIVERGENCE,
            "KXMVECROSSCATEGORY-S2026ASUMRZU5RP3GYQJS-C5FQS55WC: result 'maybe' is not a "
            "binary resolution",
        ),
        (
            {"settlement_value_dollars": "bad", "latest_expiration_time": "x"},
            ReasonCode.TICK_OFF_GRID,
            "not a decimal: 'bad'",
        ),
    ],
)
def test_the_earliest_broken_resolution_field_wins_the_refusal(
    overrides: dict[str, Any], reason: ReasonCode, detail: str
) -> None:
    refused = parse_resolution(settled_with(**overrides), ts_recv_ms=1)

    assert isinstance(refused, Refusal)
    assert refused.reason is reason
    assert refused.detail == detail


def test_an_empty_result_is_an_absence_before_the_settlement_value_is_read() -> None:
    payload = settled_with(result="", settlement_value_dollars="bad")

    assert parse_resolution(payload, ts_recv_ms=1) is None


# --------------------------------------------------------------- strike reads (3-tuple)


def strike_payload(**fields: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {"ticker": "KXQA-1"}
    payload.update(fields)
    return payload


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param({}, id="strike_type-absent"),
        pytest.param({"strike_type": None}, id="strike_type-none"),
        pytest.param({"strike_type": "custom"}, id="custom"),
        pytest.param({"strike_type": "structured"}, id="structured"),
        pytest.param({"strike_type": ""}, id="empty-string"),
    ],
)
def test_a_strike_type_that_names_no_bound_reads_as_an_unbounded_point(
    payload: dict[str, Any],
) -> None:
    assert read_strike(payload) == (Comparator.EQ, None, None)


@pytest.mark.parametrize(
    ("floor", "cap", "expected"),
    [
        pytest.param(30000, 34999.99, (30_000_000_000, 34_999_990_000), id="ints"),
        pytest.param("30000", "34999.99", (30_000_000_000, 34_999_990_000), id="strings"),
        pytest.param("0.0001", "0.0002", (100, 200), id="sub-cent"),
        pytest.param(Decimal("-1"), Decimal("0"), (-1_000_000, 0), id="negative-floor"),
    ],
)
def test_between_reads_both_bounds_into_micros(
    floor: Any, cap: Any, expected: tuple[int, int]
) -> None:
    strike = read_strike(strike_payload(strike_type="between", floor_strike=floor, cap_strike=cap))

    assert strike == (Comparator.BETWEEN, *expected)


@pytest.mark.parametrize(
    ("bound", "expected_micros"),
    [(0, 0), (0.0, 0), (25000, 25_000_000_000), ("0.0001", 100)],
)
def test_a_between_whose_bounds_are_equal_reads_as_a_point_claim(
    bound: Any, expected_micros: int
) -> None:
    strike = read_strike(
        strike_payload(strike_type="between", floor_strike=bound, cap_strike=bound)
    )

    assert strike == (Comparator.EQ, expected_micros, None)


@pytest.mark.parametrize(
    ("payload", "field"),
    [
        pytest.param(
            {"strike_type": "between", "cap_strike": 34999.99}, "floor_strike", id="no-floor"
        ),
        pytest.param({"strike_type": "between", "floor_strike": 30000}, "cap_strike", id="no-cap"),
        pytest.param(
            {"strike_type": "between", "floor_strike": None, "cap_strike": 1},
            "floor_strike",
            id="null-floor",
        ),
        pytest.param(
            {"strike_type": "between", "floor_strike": 0, "cap_strike": None},
            "cap_strike",
            id="null-cap",
        ),
    ],
)
def test_between_refuses_and_names_the_bound_that_is_missing(
    payload: dict[str, Any], field: str
) -> None:
    refused = read_strike(payload)

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == f"strike_type 'between' needs {field} and it is absent"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("floor_strike", True),
        ("floor_strike", False),
        ("floor_strike", [1]),
        ("floor_strike", {"raw": 1}),
        ("cap_strike", True),
        ("cap_strike", [1]),
    ],
)
def test_between_refuses_a_bound_that_is_not_a_venue_number(field: str, value: object) -> None:
    payload = {"strike_type": "between", "floor_strike": 0, "cap_strike": 1, field: value}

    refused = read_strike(payload)

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail.startswith(f"{field} "), refused.detail
    assert "is not a venue number" in refused.detail
    assert "\n" not in refused.detail


@pytest.mark.parametrize("text", ["abc", "", "1,5", "0x10", "30000 dollars"])
@pytest.mark.parametrize("strike_type", ["between", "greater"])
def test_a_non_numeric_bound_string_is_refused_and_never_escapes_as_an_exception(
    strike_type: str, text: str
) -> None:
    payload = {"strike_type": strike_type, "floor_strike": text, "cap_strike": 1}

    refused = read_strike(payload)

    assert isinstance(refused, Refusal), f"read_strike raised or returned {refused!r}"
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert "floor_strike" in refused.detail


def test_between_refuses_a_non_finite_or_out_of_range_bound() -> None:
    infinite = read_strike(
        strike_payload(strike_type="between", floor_strike=float("inf"), cap_strike=1)
    )
    huge = read_strike(
        strike_payload(strike_type="between", floor_strike=10**18, cap_strike=10**19)
    )

    for refused in (infinite, huge):
        assert isinstance(refused, Refusal), refused
        assert refused.reason is ReasonCode.TICK_OFF_GRID


@pytest.mark.parametrize(
    ("strike_type", "floor", "cap", "expected"),
    [
        ("greater", 4.5, None, (Comparator.GT, 4_500_000, None)),
        ("greater_or_equal", 4.5, None, (Comparator.GE, 4_500_000, None)),
        ("less", None, 4.5, (Comparator.LT, 4_500_000, None)),
        ("less_or_equal", None, 4.5, (Comparator.LE, 4_500_000, None)),
    ],
)
def test_one_sided_strike_types_keep_their_comparator_and_a_null_cap(
    strike_type: str, floor: float | None, cap: float | None, expected: tuple[Any, ...]
) -> None:
    payload = strike_payload(strike_type=strike_type)
    if floor is not None:
        payload["floor_strike"] = floor
    if cap is not None:
        payload["cap_strike"] = cap

    assert read_strike(payload) == expected


@pytest.mark.parametrize("strike_type", ["scalar", "combo", "range", 5, {"kind": "x"}])
def test_an_unknown_strike_type_keeps_the_scalar_or_combo_refusal(strike_type: object) -> None:
    refused = read_strike(strike_payload(strike_type=strike_type))

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.SCALAR_OR_COMBO
    assert "not a readable binary strike" in refused.detail


def test_a_between_market_parses_to_a_version_carrying_both_bounds() -> None:
    payload = market_dict(strike_type="between", floor_strike=30000, cap_strike=34999.99)

    version = parse_market(payload, ts_recv_ms=1)

    assert isinstance(version, MarketVersion)
    assert version.comparator is Comparator.BETWEEN
    assert version.threshold_micros == 30_000_000_000
    assert version.cap_threshold_micros == 34_999_990_000


def test_a_record_without_the_strike_type_key_parses_to_an_unbounded_point() -> None:
    payload = market_dict()
    del payload["strike_type"]

    version = parse_market(payload, ts_recv_ms=1)

    assert isinstance(version, MarketVersion)
    assert version.comparator is Comparator.EQ
    assert version.threshold_micros is None
    assert version.cap_threshold_micros is None


def test_a_degenerate_between_parses_to_a_point_claim_not_a_zero_width_band() -> None:
    payload = market_dict(strike_type="between", floor_strike=0, cap_strike=0)

    version = parse_market(payload, ts_recv_ms=1)

    assert isinstance(version, MarketVersion)
    assert version.comparator is Comparator.EQ
    assert version.threshold_micros == 0
    assert version.cap_threshold_micros is None


def test_a_between_with_its_floor_above_its_cap_is_refused_not_normalized() -> None:
    payload = market_dict(strike_type="between", floor_strike=34999.99, cap_strike=30000)

    refused = parse_market(payload, ts_recv_ms=1)

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert "did not form a valid MarketVersion" in refused.detail
