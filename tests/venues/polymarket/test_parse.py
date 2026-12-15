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
)
from pme.venues.polymarket.parse import (
    EventMarket,
    PolymarketEvent,
    PricePoint,
    TokenMapping,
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
from pme.venues.polymarket.parse_market import token_version

FIXTURES = Path(__file__).parent / "fixtures"
_OPENED: set[str] = set()
TS_RECV = 1_765_791_600_123


def fixture(name: str) -> Any:
    _OPENED.add(name)
    return json.loads((FIXTURES / name).read_text())


def micros(text: str) -> int:
    return int(Decimal(text) * 1_000_000)


def test_a_v1_market_takes_clob_token_ids_and_ignores_a_populated_position_ids() -> None:
    market = fixture("gamma_markets_200.json")[0]
    assert market["version"] == "v1"
    assert market["positionIds"], "the capture must populate positionIds for this to prove"
    clob_ids = json.loads(market["clobTokenIds"])

    version = parse_market(market, ts_recv_ms=TS_RECV)
    assert isinstance(version, MarketVersion)
    assert [outcome.token_id for outcome in version.outcomes] == clob_ids
    assert [outcome.token_id for outcome in version.outcomes] != market["positionIds"]


def test_a_v2_market_takes_position_ids_and_ignores_clob_token_ids() -> None:
    market = fixture("gamma_market_single_200.json")
    assert market["version"] == "v2"
    assert market["clobTokenIds"], "the payload must carry the other family for this to prove"

    version = parse_market(market, ts_recv_ms=TS_RECV)
    assert isinstance(version, MarketVersion)
    assert [outcome.token_id for outcome in version.outcomes] == market["positionIds"]
    assert json.loads(market["clobTokenIds"]) != market["positionIds"]


def test_a_gamma_object_maps_onto_a_version_with_the_documented_choices() -> None:
    market = fixture("gamma_market_single_200.json")
    version = parse_market(market, ts_recv_ms=TS_RECV)
    assert isinstance(version, MarketVersion)

    assert version.venue == "polymarket"
    assert version.venue_market_id == market["id"]
    assert version.market_type == market["marketType"] == "normal"
    assert market["groupItemTitle"]
    assert version.group_role is GroupRole.MEMBER
    assert version.comparator is Comparator.EQ
    assert version.threshold_micros is None
    assert version.time_basis == "instant"
    assert version.deadline_ms is None
    assert version.tick_micros == micros("0.001") == 1_000
    assert version.market_status is MarketStatus.ACTIVE
    assert version.rules_primary == market["description"]
    assert version.venue_status_raw is None
    assert [outcome.label for outcome in version.outcomes] == json.loads(market["outcomes"])


def test_a_whole_market_and_a_closed_market_map_roles_and_lifecycle() -> None:
    page = fixture("gamma_markets_keyset_200.json")
    whole = parse_market(page["markets"][0], ts_recv_ms=TS_RECV)
    assert isinstance(whole, MarketVersion)
    assert page["markets"][0]["groupItemTitle"] == ""
    assert whole.group_role is GroupRole.WHOLE
    assert whole.market_type == "binary"

    closed = page["markets"][1]
    closed_version = parse_market(closed, ts_recv_ms=TS_RECV)
    assert isinstance(closed_version, MarketVersion)
    assert closed["closed"] is True
    assert closed_version.market_status is MarketStatus.CLOSED


def test_the_34_digit_gamma_price_refuses_and_never_becomes_zero() -> None:
    market = fixture("gamma_events_200.json")[0]["markets"][0]
    prices = json.loads(market["outcomePrices"])
    assert prices[0] == "0.0000004113679809846114013590098187297978"
    assert Decimal(prices[0]) < Decimal("0.0000005")

    refused = parse_market(market, ts_recv_ms=TS_RECV)
    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.PRICE_BELOW_TICK


def test_a_malformed_declared_json_string_refuses_with_the_field_named() -> None:
    market = fixture("gamma_market_single_200.json")
    for field, broken in (
        ("outcomes", "not json"),
        ("outcomePrices", '{"a": 1}'),
        ("umaResolutionStatuses", "{}"),
    ):
        refused = parse_market(dict(market, **{field: broken}), ts_recv_ms=TS_RECV)
        assert isinstance(refused, Refusal), field
        assert refused.reason is ReasonCode.TICK_OFF_GRID
        assert field in refused.detail, refused.detail


def test_an_oversized_declared_json_string_is_refused_rather_than_parsed() -> None:
    market = fixture("gamma_market_single_200.json")
    oversized = "[" + ",".join(['"x"'] * 4_000) + "]"
    refused = parse_market(dict(market, outcomes=oversized), ts_recv_ms=TS_RECV)
    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert "outcomes" in refused.detail
    assert "cap" in refused.detail


def test_a_malformed_token_key_refuses_instead_of_raising() -> None:
    market = fixture("gamma_markets_200.json")[0]
    refused = parse_market(dict(market, clobTokenIds='["only-one"]'), ts_recv_ms=TS_RECV)
    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert "clobTokenIds" in refused.detail


def test_an_absent_or_unknown_version_refuses_because_the_token_field_depends_on_it() -> None:
    market = fixture("gamma_market_single_200.json")
    for version in (None, "", "v3", 1):
        payload = {key: value for key, value in market.items() if key != "version"}
        if version is not None:
            payload["version"] = version
        refused = parse_market(payload, ts_recv_ms=TS_RECV)
        assert isinstance(refused, Refusal), version
        assert refused.reason is ReasonCode.TICK_OFF_GRID
        assert "version" in refused.detail


def test_a_non_binary_outcome_set_and_an_absent_tick_are_refused() -> None:
    market = fixture("gamma_market_single_200.json")

    three = dict(
        market,
        outcomes='["A", "B", "C"]',
        outcomePrices='["0.2", "0.3", "0.5"]',
    )
    refused = parse_market(three, ts_recv_ms=TS_RECV)
    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.SCALAR_OR_COMBO

    bandless = {key: value for key, value in market.items() if key != "orderPriceMinTickSize"}
    tickless = parse_market(bandless, ts_recv_ms=TS_RECV)
    assert isinstance(tickless, Refusal)
    assert tickless.reason is ReasonCode.TICK_UNKNOWN


def test_an_absent_closed_boolean_is_refused_rather_than_read_as_open() -> None:
    market = fixture("gamma_market_single_200.json")
    refused = parse_market(
        {key: value for key, value in market.items() if key != "closed"}, ts_recv_ms=TS_RECV
    )
    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert "closed" in refused.detail


def test_clob_rewards_is_an_array_and_is_never_decoded() -> None:
    market = fixture("gamma_market_single_200.json")
    assert isinstance(market["clobRewards"], list)
    assert isinstance(parse_market(market, ts_recv_ms=TS_RECV), MarketVersion)


def test_tradability_is_read_from_the_markets_shape_and_absence_is_incomplete() -> None:
    market = fixture("gamma_market_single_200.json")
    report = read_tradability(market)
    assert isinstance(report, TradabilityReport)
    assert report.tradability is Tradability.TRADABLE
    assert report.incomplete_fields == ()

    for field in ("orderMinSize", "acceptingOrders", "orderPriceMinTickSize", "closed"):
        partial = {key: value for key, value in market.items() if key != field}
        incomplete = read_tradability(partial)
        assert isinstance(incomplete, TradabilityReport)
        assert incomplete.tradability is Tradability.INCOMPLETE, field
        assert incomplete.incomplete_fields == (field,), field

    not_accepting = read_tradability(dict(market, acceptingOrders=False))
    assert isinstance(not_accepting, TradabilityReport)
    assert not_accepting.tradability is Tradability.UNTRADABLE
    assert not_accepting.incomplete_fields == ()

    closed = fixture("gamma_markets_keyset_200.json")["markets"][1]
    closed_report = read_tradability(closed)
    assert isinstance(closed_report, TradabilityReport)
    assert closed["closed"] is True
    assert closed_report.tradability is Tradability.UNTRADABLE


def test_an_event_nested_market_is_incomplete_until_refetched_by_key() -> None:
    event = fixture("gamma_events_200.json")[0]
    nested = event["markets"][0]
    assert "acceptingOrders" not in nested

    parsed = parse_event_market(nested, ts_recv_ms=TS_RECV)
    assert isinstance(parsed, EventMarket)
    assert parsed.venue_market_id == nested["id"]
    assert parsed.condition_id == nested["conditionId"]
    assert parsed.tradability.tradability is Tradability.INCOMPLETE
    assert parsed.tradability.incomplete_fields == (
        "acceptingOrders",
        "orderMinSize",
        "orderPriceMinTickSize",
    )

    complete = dict(nested, acceptingOrders=True, orderMinSize=5, orderPriceMinTickSize=0.001)
    still = parse_event_market(complete, ts_recv_ms=TS_RECV)
    assert isinstance(still, EventMarket)
    assert still.tradability == TradabilityReport(
        tradability=Tradability.INCOMPLETE, incomplete_fields=("event_nested_market",)
    )


def test_an_event_keeps_its_identity_grouping_and_discovery_list() -> None:
    event = fixture("gamma_events_200.json")[0]
    parsed = parse_event(event, ts_recv_ms=TS_RECV)
    assert isinstance(parsed, PolymarketEvent)
    assert parsed.event_id == event["id"] == "2890"
    assert parsed.ticker == event["ticker"]
    assert parsed.title == event["title"]
    assert parsed.description == event["description"]
    assert parsed.category == event["category"] == "Sports"
    assert parsed.closed is True
    assert parsed.neg_risk is event["enableNegRisk"] is False
    assert parsed.market_ids == tuple(market["id"] for market in event["markets"]) == ("239826",)


def test_the_book_best_bid_is_the_last_ascending_bid_and_the_best_ask_the_last_ask() -> None:
    payload = fixture("clob_book_200.json")
    view = parse_book(payload, ts_recv_ms=TS_RECV)
    assert isinstance(view, BookView)
    assert view.status is BookStatus.LIVE
    assert view.crossed is False
    assert view.market_id == payload["market"]
    assert view.seq_or_hash == payload["hash"]
    assert view.ts_exchange_ms == int(payload["timestamp"])
    assert view.age_ms == TS_RECV - int(payload["timestamp"])
    assert view.age_basis == "VENUE"

    bids = payload["bids"]
    asks = payload["asks"]
    assert view.best_bid == micros(bids[-1]["price"]) == 490_000
    assert view.best_ask == micros(asks[-1]["price"]) == 510_000
    assert [(level.price_micros, level.qty_micros) for level in view.levels_bid] == [
        (micros(level["price"]), micros(level["size"])) for level in reversed(bids)
    ]
    assert [(level.price_micros, level.qty_micros) for level in view.levels_ask] == [
        (micros(level["price"]), micros(level["size"])) for level in reversed(asks)
    ]
    assert {level.qty_basis for level in view.levels_bid + view.levels_ask} == {QtyBasis.SHARE}


def test_a_book_without_a_hash_or_a_timestamp_reports_age_unverifiable() -> None:
    payload = {
        key: value
        for key, value in fixture("clob_book_200.json").items()
        if key not in {"hash", "timestamp"}
    }

    view = parse_book(payload, ts_recv_ms=TS_RECV)
    assert isinstance(view, BookView)
    assert view.seq_or_hash is None
    assert view.ts_exchange_ms is None
    assert view.age_ms is None
    assert view.reason is ReasonCode.AGE_UNVERIFIABLE
    assert view.status is BookStatus.LIVE


def test_an_absent_side_key_stays_empty_and_reads_incomplete_never_a_zero_price() -> None:
    payload = fixture("clob_book_empty_side_200.json")
    assert "asks" not in payload

    view = parse_book(payload, ts_recv_ms=TS_RECV)
    assert isinstance(view, BookView)
    assert view.levels_ask == ()
    assert view.best_ask is None
    assert view.best_ask != 0
    assert view.status is BookStatus.INCOMPLETE
    assert view.reason is ReasonCode.MISSING_SIDE


def test_a_zero_size_level_is_absent_and_never_becomes_a_best_price() -> None:
    payload = fixture("clob_book_200.json")
    with_zero = dict(payload, bids=[*payload["bids"], {"price": "0.60", "size": "0"}])

    view = parse_book(with_zero, ts_recv_ms=TS_RECV)
    assert isinstance(view, BookView)
    assert view.best_bid == 490_000
    assert 0 not in {level.qty_micros for level in view.levels_bid}


def test_a_batch_book_parses_per_token() -> None:
    batch = fixture("clob_books_200.json")
    parsed = parse_books(batch, ts_recv_ms=TS_RECV)
    assert isinstance(parsed, tuple)
    assert len(parsed) == len(batch) == 2
    for (token_id, view), source in zip(parsed, batch, strict=True):
        assert isinstance(view, BookView)
        assert token_id == source["asset_id"]
        assert view.best_bid == micros(source["bids"][-1]["price"])
        assert view.best_ask == micros(source["asks"][-1]["price"])


def test_the_69_sentinel_never_reaches_micros_and_payouts_stay_integer_micro_usdc() -> None:
    payload = fixture("data_resolutions_200.json")
    assert payload["proposed_price"] == 69

    resolution = parse_resolution(payload, ts_recv_ms=TS_RECV)
    assert isinstance(resolution, Resolution)
    assert resolution.market_id == payload["condition_id"]
    assert resolution.status == payload["status"] == "resolved"
    assert resolution.observed_at_ms == TS_RECV
    assert resolution.proposed_price is None
    assert resolution.payouts_micro_usdc == (1_000_000, 0)
    assert resolution.symmetric_payout is False
    assert resolution.settlement_value_micros == micros("1")


def test_a_fifty_fifty_split_derives_a_symmetric_payout_from_the_contract() -> None:
    payload = fixture("data_resolutions_split_200.json")
    assert payload["proposed_price"] == "69.0"

    resolution = parse_resolution(payload, ts_recv_ms=TS_RECV)
    assert isinstance(resolution, Resolution)
    assert resolution.payouts_micro_usdc == (500_000, 500_000)
    assert resolution.symmetric_payout is True
    assert resolution.proposed_price is None


def test_a_payout_set_that_is_not_a_binary_pair_refuses() -> None:
    payload = fixture("data_resolutions_200.json")

    refused = parse_resolution(dict(payload, payouts=[1_000_000]), ts_recv_ms=TS_RECV)
    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.SCALAR_OR_COMBO

    rescaled = parse_resolution(dict(payload, payouts=[100_000_000, 0]), ts_recv_ms=TS_RECV)
    assert isinstance(rescaled, Refusal)
    assert rescaled.reason is ReasonCode.TICK_OFF_GRID


def test_the_sentinel_helper_refuses_every_spelling_and_converts_a_real_price() -> None:
    for sentinel in (69, "69", "69.0", " 69 "):
        assert proposed_price_micros(sentinel) is None, sentinel
    assert proposed_price_micros(None) is None
    assert proposed_price_micros("0.69") == 690_000
    assert proposed_price_micros(0.5) == 500_000
    assert isinstance(proposed_price_micros("not a price"), Refusal)
    assert isinstance(proposed_price_micros(True), Refusal)


def test_terminal_point_dropped() -> None:
    payload = fixture("data_prices_history_200.json")
    points = payload["history"]
    assert points[-1]["resolution_seconds"] == 0
    kept = points[:-1]
    assert kept and kept[-1]["resolution_seconds"] != 0

    parsed = parse_price_history(payload, ts_recv_ms=TS_RECV)
    assert isinstance(parsed, tuple)
    assert parsed == tuple(
        PricePoint(
            ts_ms=point["t"] * 1_000,
            price_micros=micros(str(point["p"])),
            resolution_seconds=point["resolution_seconds"],
        )
        for point in kept
    )
    assert len(parsed) == len(points) - 1


def test_only_the_trailing_zero_width_point_is_dropped() -> None:
    middle_zero = {
        "history": [
            {"t": 1, "p": 0.4, "resolution_seconds": 0},
            {"t": 2, "p": 0.5, "resolution_seconds": 86_400},
        ]
    }
    kept = parse_price_history(middle_zero, ts_recv_ms=TS_RECV)
    assert isinstance(kept, tuple)
    assert [point.resolution_seconds for point in kept] == [0, 86_400]

    real_tail = {"history": [{"t": 3, "p": 0.5, "resolution_seconds": 60}]}
    tail = parse_price_history(real_tail, ts_recv_ms=TS_RECV)
    assert isinstance(tail, tuple)
    assert len(tail) == 1


def test_a_history_point_without_its_bucket_width_or_a_usable_price_refuses() -> None:
    without_width = {"history": [{"t": 1, "p": 0.4}]}
    refused = parse_price_history(without_width, ts_recv_ms=TS_RECV)
    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert "resolution_seconds" in refused.detail

    absurd = {"history": [{"t": 1, "p": 1.5, "resolution_seconds": 60}]}
    out_of_domain = parse_price_history(absurd, ts_recv_ms=TS_RECV)
    assert isinstance(out_of_domain, Refusal)
    assert out_of_domain.reason is ReasonCode.TICK_OFF_GRID


def test_the_token_page_carries_both_id_families_with_their_version() -> None:
    payload = fixture("data_tokens_200.json")
    parsed = parse_tokens(payload, ts_recv_ms=TS_RECV)
    assert isinstance(parsed, tuple)
    assert len(parsed) == len(payload) == 4
    for mapping, source in zip(parsed, payload, strict=True):
        assert isinstance(mapping, TokenMapping)
        assert mapping.token_id == source["token_id"]
        assert mapping.condition_id == source["condition_id"]
        assert mapping.outcome_index == source["outcome_index"]
        assert mapping.version == source["version"]
    assert {mapping.version for mapping in parsed} == {"v1", "v2"}

    refused = parse_tokens([dict(payload[0], version="v3")], ts_recv_ms=TS_RECV)
    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID


def test_a_keyset_page_carries_its_markets_and_the_cursor_that_ends_the_walk() -> None:
    page = fixture("gamma_markets_keyset_200.json")
    items = page_items(page)
    assert isinstance(items, tuple)
    assert [item["id"] for item in items] == [market["id"] for market in page["markets"]]
    assert next_cursor(page) == page["next_cursor"]

    terminal = fixture("gamma_markets_keyset_terminal_200.json")
    assert "next_cursor" not in terminal
    assert next_cursor(terminal) is None
    terminal_items = page_items(terminal)
    assert isinstance(terminal_items, tuple)
    assert len(terminal_items) == 1

    assert next_cursor({"markets": [], "next_cursor": ""}) is None
    assert page_items({"markets": []}) == ()


def test_one_bad_market_does_not_abort_the_page() -> None:
    page = fixture("gamma_markets_keyset_200.json")
    items = page_items(page)
    assert isinstance(items, tuple)
    poisoned = dict(items[0], outcomePrices='["x", "0.5"]')
    results = [parse_market(item, ts_recv_ms=TS_RECV) for item in (poisoned, *items)]

    assert isinstance(results[0], Refusal)
    assert all(isinstance(result, MarketVersion) for result in results[1:])


PARSERS: list[tuple[str, Callable[..., Any], dict[str, Any]]] = [
    ("parse_market", parse_market, {"ts_recv_ms": 1}),
    ("parse_event", parse_event, {"ts_recv_ms": 1}),
    ("parse_event_market", parse_event_market, {"ts_recv_ms": 1}),
    ("parse_book", parse_book, {"ts_recv_ms": 1}),
    ("parse_books", parse_books, {"ts_recv_ms": 1}),
    ("parse_price_history", parse_price_history, {"ts_recv_ms": 1}),
    ("parse_tokens", parse_tokens, {"ts_recv_ms": 1}),
    ("parse_resolution", parse_resolution, {"ts_recv_ms": 1}),
    ("page_items", page_items, {}),
    ("next_cursor", next_cursor, {}),
]


@pytest.mark.parametrize(("name", "parser", "kwargs"), PARSERS)
@pytest.mark.parametrize("payload", [None, (), "x", 7, {}, [{}], [None]])
def test_every_parser_refuses_a_payload_it_cannot_read(
    name: str, parser: Callable[..., Any], kwargs: dict[str, Any], payload: object
) -> None:
    result = parser(payload, **kwargs)
    assert isinstance(result, Refusal), f"{name}({payload!r}) returned {result!r}"
    assert result.reason in {ReasonCode.TICK_OFF_GRID, ReasonCode.NO_BOOK}
    assert result.detail


def test_every_fixture_is_consumed_by_a_case() -> None:
    error_fixtures = {
        "gamma_offset_422.json",
        "clob_batch_get_400.json",
        "clob_prices_history_410.json",
        "polymarket_425_retry_after.json",
        "polymarket_429_no_retry_after.json",
    }
    on_disk = {path.name for path in FIXTURES.glob("*.json")}
    assert on_disk - error_fixtures == _OPENED


EXPECTED_PUBLIC_EXPORTS = [
    "EventMarket",
    "PolymarketEvent",
    "PricePoint",
    "TokenMapping",
    "Tradability",
    "TradabilityReport",
    "next_cursor",
    "page_items",
    "parse_book",
    "parse_books",
    "parse_event",
    "parse_event_market",
    "parse_market",
    "parse_price_history",
    "parse_resolution",
    "parse_tokens",
    "proposed_price_micros",
    "read_tradability",
]

FACADE_OWNERS = {
    "pme.venues.polymarket.parse_book": ["parse_book", "parse_books"],
    "pme.venues.polymarket.parse_data": [
        "PricePoint",
        "TokenMapping",
        "next_cursor",
        "page_items",
        "parse_price_history",
        "parse_resolution",
        "parse_tokens",
        "proposed_price_micros",
    ],
    "pme.venues.polymarket.parse_market": [
        "EventMarket",
        "PolymarketEvent",
        "Tradability",
        "TradabilityReport",
        "parse_event",
        "parse_event_market",
        "parse_market",
        "read_tradability",
    ],
}


def test_the_parse_facade_keeps_its_eighteen_name_export_list() -> None:
    facade = importlib.import_module("pme.venues.polymarket.parse")

    assert len(facade.__all__) == 18
    assert sorted(facade.__all__) == EXPECTED_PUBLIC_EXPORTS
    assert [name for name in facade.__all__ if not hasattr(facade, name)] == []


def test_every_facade_name_resolves_to_the_implementation_object() -> None:
    facade = importlib.import_module("pme.venues.polymarket.parse")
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
        ("", "version is a str, not 'v1' or 'v2'; the token field depends on it"),
        ("   ", "version is a str, not 'v1' or 'v2'; the token field depends on it"),
        (None, "version is a NoneType, not 'v1' or 'v2'; the token field depends on it"),
        (5, "version is a int, not 'v1' or 'v2'; the token field depends on it"),
        (True, "version is a bool, not 'v1' or 'v2'; the token field depends on it"),
        ([], "version is a list, not 'v1' or 'v2'; the token field depends on it"),
        ("v3", "version is a str, not 'v1' or 'v2'; the token field depends on it"),
    ],
)
def test_token_version_refuses_non_str_blank_and_far_inputs_without_a_hint(
    raw: object, detail: str
) -> None:
    refused = token_version({"version": raw})

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == detail
    assert "nearest known version" not in refused.detail


def test_token_version_hints_the_nearest_known_version_for_a_near_miss() -> None:
    refused = token_version({"version": "v"})

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == (
        "version is a str, not 'v1' or 'v2'; the token field depends on it; "
        "nearest known version 'v1'"
    )


def test_token_version_accepts_v1_and_v2_and_refuses_a_missing_key() -> None:
    assert token_version({"version": "v1"}) == "v1"
    assert token_version({"version": "v2"}) == "v2"
    refused = token_version({})
    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID


def market_with(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = fixture("gamma_market_single_200.json")
    payload.update(overrides)
    return payload


@pytest.mark.parametrize(
    ("overrides", "reason", "detail"),
    [
        (
            {"id": "", "version": "v9"},
            ReasonCode.TICK_OFF_GRID,
            "id is absent, empty or not a string",
        ),
        (
            {"version": "v9", "outcomes": "not json"},
            ReasonCode.TICK_OFF_GRID,
            "version is a str, not 'v1' or 'v2'; the token field depends on it",
        ),
        (
            {"outcomes": "[]", "outcomePrices": "not json"},
            ReasonCode.TICK_OFF_GRID,
            "outcomePrices is not decodable JSON text",
        ),
        (
            {"outcomes": '["A"]', "outcomePrices": '["1","0"]'},
            ReasonCode.SCALAR_OR_COMBO,
            "{id}: outcomes=1 outcomePrices=2, and a binary market has 2 of each",
        ),
        (
            {"outcomes": '["A",""]', "outcomePrices": '["x","0"]'},
            ReasonCode.TICK_OFF_GRID,
            "outcomes[1] is a str, not a non-empty label",
        ),
        (
            {"outcomePrices": '["x","0"]', "closed": "yes"},
            ReasonCode.TICK_OFF_GRID,
            "not a decimal: 'x'",
        ),
        (
            {"closed": "yes", "orderPriceMinTickSize": None, "tickSize": None},
            ReasonCode.TICK_UNKNOWN,
            "no orderPriceMinTickSize or tickSize: an unknown tick must never default",
        ),
        (
            {"clobTokenIds": "[]", "closed": "yes"},
            ReasonCode.TICK_OFF_GRID,
            "closed is absent or not a JSON boolean; the lifecycle is unknown",
        ),
    ],
)
def test_the_earliest_broken_market_field_wins_the_refusal(
    overrides: dict[str, Any], reason: ReasonCode, detail: str
) -> None:
    payload = market_with(**overrides)
    refused = parse_market(payload, ts_recv_ms=1)

    assert isinstance(refused, Refusal)
    assert refused.reason is reason
    assert refused.detail == detail.replace("{id}", payload["id"])


def resolution_with(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = fixture("data_resolutions_200.json")
    payload.update(overrides)
    return payload


@pytest.mark.parametrize(
    ("overrides", "reason", "detail"),
    [
        (
            {"condition_id": "", "status": ""},
            ReasonCode.TICK_OFF_GRID,
            "condition_id is absent, empty or not a string",
        ),
        (
            {"status": "", "payouts": [1]},
            ReasonCode.TICK_OFF_GRID,
            "status is absent, empty or not a string",
        ),
        (
            {"payouts": [1], "proposed_price": "abc"},
            ReasonCode.SCALAR_OR_COMBO,
            "{id}: payouts is not the 2-sided pair a binary resolution carries",
        ),
        (
            {"payouts": ["x", 0], "proposed_price": "abc"},
            ReasonCode.TICK_OFF_GRID,
            "payouts[0] is a str, not integer micro-USDC",
        ),
        (
            {"payouts": [1, 0], "proposed_price": "abc", "final_price": "zzz"},
            ReasonCode.TICK_OFF_GRID,
            "proposed_price is not a decimal",
        ),
    ],
)
def test_the_earliest_broken_resolution_field_wins_the_refusal(
    overrides: dict[str, Any], reason: ReasonCode, detail: str
) -> None:
    payload = resolution_with(**overrides)
    refused = parse_resolution(payload, ts_recv_ms=1)

    assert isinstance(refused, Refusal)
    assert refused.reason is reason
    assert refused.detail == detail.replace("{id}", payload["condition_id"])


def token_page_with(**overrides: Any) -> list[dict[str, Any]]:
    page: list[dict[str, Any]] = fixture("data_tokens_200.json")
    page[0].update(overrides)
    return page


@pytest.mark.parametrize(
    ("overrides", "detail"),
    [
        (
            {"token_id": "", "condition_id": ""},
            "tokens[0].token_id is absent, empty or not a string",
        ),
        (
            {"condition_id": "", "outcome_index": -1},
            "tokens[0].condition_id is absent, empty or not a string",
        ),
        (
            {"outcome_index": -1, "version": "v9"},
            "tokens[0].outcome_index is a int, not a non-negative integer",
        ),
        (
            {"version": "v9"},
            "tokens[0].version is a str, not 'v1' or 'v2'",
        ),
    ],
)
def test_the_earliest_broken_token_field_wins_the_refusal(
    overrides: dict[str, Any], detail: str
) -> None:
    refused = parse_tokens(token_page_with(**overrides), ts_recv_ms=1)

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == detail
