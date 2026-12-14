import json
from pathlib import Path
from typing import Any, cast

import pytest
from hypothesis import given
from hypothesis import settings as hyp_settings
from hypothesis import strategies as st
from pydantic import ValidationError

from pme.contracts.book import (
    BookDelta,
    BookLevel,
    BookView,
    assemble_view,
    best,
    is_crossed,
    normalize_best_first,
)
from pme.contracts.enums import (
    BookStatus,
    QtyBasis,
    ReasonCode,
)

FIXTURES = Path(__file__).parent / "fixtures"
MICROS_PER_UNIT = 1_000_000

level_strategy = st.builds(
    BookLevel,
    price_micros=st.integers(0, 1_000_000),
    qty_micros=st.integers(0, 1_000_000),
    qty_basis=st.sampled_from(list(QtyBasis)),
)
side_strategy = st.lists(level_strategy, max_size=50, unique_by=lambda level: level.price_micros)
price_or_none = st.one_of(st.none(), st.integers(0, 1_000_000))


def _prices(levels: tuple[BookLevel, ...] | list[BookLevel]) -> list[int]:
    return [level.price_micros for level in levels]


def _load_fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


def _levels_from_pairs(pairs: list[list[int]]) -> list[BookLevel]:
    return [
        BookLevel(price_micros=price, qty_micros=qty, qty_basis=QtyBasis.CONTRACT)
        for price, qty in pairs
    ]


def _assemble(**overrides: Any) -> BookView:
    fields: dict[str, Any] = {
        "venue": "kalshi",
        "market_id": "KXTEST-24DEC-ALPHA",
        "levels_bid": [BookLevel(price_micros=450_000, qty_micros=1, qty_basis=QtyBasis.CONTRACT)],
        "levels_ask": [BookLevel(price_micros=700_000, qty_micros=1, qty_basis=QtyBasis.CONTRACT)],
        "seq_or_hash": None,
        "ts_exchange_ms": 1_000,
        "ts_recv_ms": 1_200,
        "now_ms": 1_500,
    }
    fields.update(overrides)
    return assemble_view(**fields)


def _view(**overrides: Any) -> BookView:
    fields: dict[str, Any] = {
        "venue": "kalshi",
        "market_id": "KXTEST-24DEC-ALPHA",
        "status": BookStatus.LIVE,
        "ts_recv_ms": 0,
    }
    fields.update(overrides)
    return BookView(**fields)


def _derived_ask_yes(no_bids: list[BookLevel]) -> Any:
    best_no_bid = best(no_bids)
    assert best_no_bid is not None, "the fixture's `no` side must carry at least one bid"
    return MICROS_PER_UNIT - best_no_bid


@hyp_settings(max_examples=50, deadline=None)
@given(levels=side_strategy)
def test_descending_normalizes_an_arbitrary_order(levels: list[BookLevel]) -> None:
    normalized = normalize_best_first(levels, descending=True)
    assert _prices(normalized) == sorted(_prices(normalized), reverse=True)


@hyp_settings(max_examples=50, deadline=None)
@given(levels=side_strategy)
def test_descending_leaves_a_best_first_side_in_that_order(levels: list[BookLevel]) -> None:
    already_sorted = normalize_best_first(levels, descending=True)
    assert normalize_best_first(already_sorted, descending=True) == already_sorted


@hyp_settings(max_examples=50, deadline=None)
@given(levels=side_strategy)
def test_ascending_normalizes_an_arbitrary_order(levels: list[BookLevel]) -> None:
    normalized = normalize_best_first(levels, descending=False)
    assert _prices(normalized) == sorted(_prices(normalized))


@hyp_settings(max_examples=50, deadline=None)
@given(levels=side_strategy)
def test_ascending_leaves_a_best_first_side_in_that_order(levels: list[BookLevel]) -> None:
    already_sorted = normalize_best_first(levels, descending=False)
    assert normalize_best_first(already_sorted, descending=False) == already_sorted


def test_normalize_returns_a_tuple_for_a_list_input() -> None:
    normalized = normalize_best_first([], descending=True)
    assert isinstance(normalized, tuple)
    assert normalized == ()


@hyp_settings(max_examples=50, deadline=None)
@given(levels=side_strategy)
def test_normalize_bids_twice_equals_normalize_bids_once(levels: list[BookLevel]) -> None:
    once = normalize_best_first(levels, descending=True)
    assert normalize_best_first(once, descending=True) == once


@hyp_settings(max_examples=50, deadline=None)
@given(levels=side_strategy)
def test_normalize_asks_twice_equals_normalize_asks_once(levels: list[BookLevel]) -> None:
    once = normalize_best_first(levels, descending=False)
    assert normalize_best_first(once, descending=False) == once


@hyp_settings(max_examples=50, deadline=None)
@given(levels=side_strategy)
def test_best_of_a_normalized_bid_side_is_its_maximum_price(levels: list[BookLevel]) -> None:
    normalized = normalize_best_first(levels, descending=True)
    if not normalized:
        assert best(normalized) is None
    else:
        assert best(normalized) == max(_prices(normalized))


def test_best_of_an_absent_side_is_none_not_zero() -> None:
    assert best(()) is None
    assert best([], descending=False) is None


def test_is_crossed_is_not_argument_symmetric_because_the_two_sides_are_roles() -> None:
    assert is_crossed(0, 1) is False
    assert is_crossed(1, 0) is True


@given(bid=price_or_none, ask=price_or_none)
def test_is_crossed_is_false_in_either_order_when_a_side_is_missing(
    bid: int | None, ask: int | None
) -> None:
    if bid is None or ask is None:
        assert is_crossed(bid, ask) is False
        assert is_crossed(ask, bid) is False


@given(bid=price_or_none, ask=price_or_none)
def test_is_crossed_is_true_in_exactly_one_order_when_the_prices_differ(
    bid: int | None, ask: int | None
) -> None:
    if bid is not None and ask is not None:
        assert is_crossed(bid, ask) or is_crossed(ask, bid)
        both_crossed = is_crossed(bid, ask) and is_crossed(ask, bid)
        assert both_crossed is (bid == ask)


@given(bid=price_or_none, ask=price_or_none)
def test_is_crossed_is_true_only_when_both_are_present_and_bid_reaches_ask(
    bid: int | None, ask: int | None
) -> None:
    expected = bid is not None and ask is not None and bid >= ask
    assert is_crossed(bid, ask) is expected


def test_a_price_above_one_unit_is_refused() -> None:
    with pytest.raises(ValidationError):
        BookLevel(price_micros=1_000_001, qty_micros=1, qty_basis=QtyBasis.CONTRACT)


def test_a_negative_price_is_refused() -> None:
    with pytest.raises(ValidationError):
        BookLevel(price_micros=-1, qty_micros=1, qty_basis=QtyBasis.CONTRACT)


def test_a_string_price_is_refused() -> None:
    with pytest.raises(ValidationError):
        BookLevel(price_micros=cast(Any, "420000"), qty_micros=1, qty_basis=QtyBasis.CONTRACT)


def test_a_view_with_no_bid_levels_may_not_claim_a_best_bid() -> None:
    with pytest.raises(ValidationError):
        _view(levels_bid=(), best_bid=0)


def test_a_view_with_no_ask_levels_may_not_claim_a_best_ask() -> None:
    with pytest.raises(ValidationError):
        _view(levels_ask=(), best_ask=0)


def _level(price_micros: int) -> BookLevel:
    return BookLevel(price_micros=price_micros, qty_micros=1, qty_basis=QtyBasis.CONTRACT)


def _sided(best_bid: int | None, best_ask: int | None, **overrides: Any) -> BookView:
    bid_levels = () if best_bid is None else (_level(best_bid),)
    ask_levels = () if best_ask is None else (_level(best_ask),)
    return _view(
        levels_bid=bid_levels,
        levels_ask=ask_levels,
        best_bid=best_bid,
        best_ask=best_ask,
        **overrides,
    )


def test_a_crossed_flag_on_uncrossed_prices_is_refused() -> None:
    with pytest.raises(ValidationError, match="crossed contradicts"):
        _sided(450_000, 500_000, crossed=True)


def test_an_unset_crossed_flag_on_crossed_prices_is_refused() -> None:
    with pytest.raises(ValidationError, match="crossed contradicts"):
        _sided(600_000, 400_000, crossed=False)


def test_a_bid_that_reaches_the_ask_exactly_is_crossed() -> None:
    with pytest.raises(ValidationError, match="crossed contradicts"):
        _sided(500_000, 500_000, crossed=False)
    assert _sided(500_000, 500_000, crossed=True).crossed is True


def test_a_missing_side_cannot_be_flagged_crossed() -> None:
    with pytest.raises(ValidationError, match="crossed contradicts"):
        _sided(450_000, None, crossed=True)
    assert _sided(450_000, None).crossed is False


def test_a_benign_best_ask_beside_a_crossed_ladder_is_refused() -> None:
    with pytest.raises(ValidationError, match="contradicts"):
        _view(
            levels_bid=(_level(450_000),),
            levels_ask=(_level(400_000),),
            best_bid=450_000,
            best_ask=500_000,
            crossed=False,
        )


def test_a_crossed_ladder_with_a_false_crossed_flag_is_refused() -> None:
    with pytest.raises(ValidationError, match="crossed contradicts"):
        _view(
            levels_bid=(_level(450_000),),
            levels_ask=(_level(400_000),),
            best_bid=450_000,
            best_ask=400_000,
            crossed=False,
        )


def test_a_declared_best_bid_that_contradicts_the_ladder_is_refused() -> None:
    with pytest.raises(ValidationError, match="best_bid"):
        _view(
            levels_bid=(_level(450_000),),
            levels_ask=(_level(500_000),),
            best_bid=400_000,
            best_ask=500_000,
            crossed=False,
        )


def test_consistent_crossed_levels_with_a_true_flag_construct() -> None:
    view = _view(
        levels_bid=(_level(500_000), _level(600_000)),
        levels_ask=(_level(400_000), _level(300_000)),
        best_bid=600_000,
        best_ask=300_000,
        crossed=True,
    )

    assert view.crossed is True
    assert view.best_bid == 600_000
    assert view.best_ask == 300_000
    assert view.best_bid >= view.best_ask


def test_kalshi_bids_only_fixture_is_ordered_ascending_on_both_sides() -> None:
    orderbook = _load_fixture("kalshi_orderbook_bids_only.json")["orderbook"]

    for side in ("yes", "no"):
        raw = orderbook[side]
        prices = [price for price, _qty in raw]
        assert prices == sorted(prices), f"{side} side is not ascending: {prices}"
        assert prices[0] < prices[-1], f"{side} side needs more than one distinct price"


def test_kalshi_bids_only_best_price_is_the_last_element_on_both_sides() -> None:
    orderbook = _load_fixture("kalshi_orderbook_bids_only.json")["orderbook"]

    for side in ("yes", "no"):
        raw = orderbook[side]
        levels = _levels_from_pairs(raw)
        assert normalize_best_first(levels, descending=True)[0].price_micros == raw[-1][0]
        assert best(levels) == raw[-1][0]
        assert best(levels) != raw[0][0]


def test_kalshi_bids_only_fixture_is_not_crossed_once_the_ask_is_derived() -> None:
    orderbook = _load_fixture("kalshi_orderbook_bids_only.json")["orderbook"]
    yes_bids = _levels_from_pairs(orderbook["yes"])
    no_bids = _levels_from_pairs(orderbook["no"])

    view = _assemble(
        levels_bid=yes_bids, levels_ask=[_level_for(_derived_ask_yes(no_bids), no_bids)]
    )

    assert view.best_bid == 450_000
    assert view.best_ask == 700_000
    assert view.crossed is False
    assert view.status is BookStatus.LIVE
    assert view.reason is None


def _level_for(price_micros: int, source: list[BookLevel]) -> BookLevel:
    return BookLevel(
        price_micros=price_micros,
        qty_micros=source[-1].qty_micros,
        qty_basis=QtyBasis.CONTRACT,
    )


def test_kalshi_empty_side_fixture_really_has_one_empty_ladder() -> None:
    orderbook = _load_fixture("kalshi_orderbook_empty_side.json")["orderbook"]
    assert orderbook["yes"] == []
    assert orderbook["no"] != []


def test_an_absent_side_assembles_as_none_incomplete_and_missing_side() -> None:
    orderbook = _load_fixture("kalshi_orderbook_empty_side.json")["orderbook"]
    bid_levels = _levels_from_pairs(orderbook["yes"])
    no_bids = _levels_from_pairs(orderbook["no"])

    view = _assemble(
        levels_bid=bid_levels,
        levels_ask=[_level_for(_derived_ask_yes(no_bids), no_bids)],
    )

    assert view.best_bid is None
    assert view.best_bid != 0
    assert view.status is BookStatus.INCOMPLETE
    assert view.reason is ReasonCode.MISSING_SIDE
    assert view.best_ask == 700_000
    assert view.crossed is False


def test_kalshi_crossed_fixture_crosses_as_bids_because_asks_are_derived() -> None:
    orderbook = _load_fixture("kalshi_orderbook_crossed.json")["orderbook"]
    yes_bids = _levels_from_pairs(orderbook["yes"])
    no_bids = _levels_from_pairs(orderbook["no"])
    best_yes_bid = best(yes_bids)
    best_no_bid = best(no_bids)
    assert best_yes_bid is not None and best_no_bid is not None
    assert best_yes_bid + best_no_bid > MICROS_PER_UNIT


def test_a_crossed_book_is_flagged_and_the_bid_reaches_the_ask() -> None:
    orderbook = _load_fixture("kalshi_orderbook_crossed.json")["orderbook"]
    yes_bids = _levels_from_pairs(orderbook["yes"])
    no_bids = _levels_from_pairs(orderbook["no"])

    view = _assemble(
        levels_bid=yes_bids,
        levels_ask=[_level_for(_derived_ask_yes(no_bids), no_bids)],
    )

    assert view.best_bid == 600_000
    assert view.best_ask == 400_000
    assert view.crossed is True
    assert view.best_bid >= view.best_ask


def test_age_ms_is_measured_from_receive_time_under_the_receive_basis() -> None:
    view = _assemble(age_basis="RECEIVE", ts_exchange_ms=1_000, ts_recv_ms=1_200, now_ms=1_500)
    assert view.age_basis == "RECEIVE"
    assert view.age_ms == 1_500 - 1_200


def test_age_ms_is_measured_from_the_venue_timestamp_by_default() -> None:
    view = _assemble(ts_exchange_ms=1_000, ts_recv_ms=1_200, now_ms=1_500)
    assert view.age_basis == "VENUE"
    assert view.age_ms == 1_500 - 1_000


def test_age_ms_is_measured_from_the_venue_timestamp_under_the_venue_basis() -> None:
    view = _assemble(age_basis="VENUE", ts_exchange_ms=1_000, ts_recv_ms=1_200, now_ms=1_500)
    assert view.age_ms == 1_500 - 1_000


def test_age_ms_is_none_when_no_clock_is_supplied() -> None:
    view = _assemble(now_ms=None)
    assert view.age_ms is None


AGE_MATRIX: tuple[tuple[str, dict[str, Any], BookStatus, ReasonCode | None, int | None], ...] = (
    (
        "missing-bid-side-beats-the-clock-and-the-caller-status",
        {"levels_bid": (), "status": BookStatus.LIVE, "now_ms": 1_500},
        BookStatus.INCOMPLETE,
        ReasonCode.MISSING_SIDE,
        None,
    ),
    (
        "missing-ask-side-beats-the-clock-and-the-caller-status",
        {"levels_ask": (), "status": BookStatus.LIVE, "now_ms": 1_500},
        BookStatus.INCOMPLETE,
        ReasonCode.MISSING_SIDE,
        None,
    ),
    (
        "no-clock-supplied",
        {"now_ms": None},
        BookStatus.LIVE,
        None,
        None,
    ),
    (
        "venue-basis-with-no-exchange-timestamp-is-unverifiable",
        {"age_basis": "VENUE", "ts_exchange_ms": None, "now_ms": 1_500},
        BookStatus.LIVE,
        ReasonCode.AGE_UNVERIFIABLE,
        None,
    ),
    (
        "clock-regression-under-the-venue-basis",
        {"age_basis": "VENUE", "ts_exchange_ms": 2_000, "ts_recv_ms": 1_200, "now_ms": 1_500},
        BookStatus.STALE,
        ReasonCode.CLOCK_REGRESSION,
        None,
    ),
    (
        "clock-regression-under-the-receive-basis",
        {"age_basis": "RECEIVE", "ts_exchange_ms": 1_000, "ts_recv_ms": 2_000, "now_ms": 1_500},
        BookStatus.STALE,
        ReasonCode.CLOCK_REGRESSION,
        None,
    ),
    (
        "receive-basis-age-is-now-minus-receive-time",
        {"age_basis": "RECEIVE", "ts_recv_ms": 1_200, "now_ms": 1_500},
        BookStatus.LIVE,
        None,
        300,
    ),
    (
        "venue-basis-age-is-now-minus-exchange-time",
        {"age_basis": "VENUE", "ts_exchange_ms": 1_000, "ts_recv_ms": 1_200, "now_ms": 1_500},
        BookStatus.LIVE,
        None,
        500,
    ),
    (
        "a-fresh-book-has-age-zero",
        {"age_basis": "RECEIVE", "ts_recv_ms": 1_500, "now_ms": 1_500},
        BookStatus.LIVE,
        None,
        0,
    ),
)


@pytest.mark.parametrize(
    ("overrides", "expected_status", "expected_reason", "expected_age_ms"),
    [case[1:] for case in AGE_MATRIX],
    ids=[case[0] for case in AGE_MATRIX],
)
def test_age_and_status_follow_the_documented_precedence(
    overrides: dict[str, Any],
    expected_status: BookStatus,
    expected_reason: ReasonCode | None,
    expected_age_ms: int | None,
) -> None:
    view = _assemble(**overrides)

    assert (view.status, view.reason, view.age_ms) == (
        expected_status,
        expected_reason,
        expected_age_ms,
    )


def test_a_negative_age_is_refused() -> None:
    with pytest.raises(ValidationError, match="age_ms must not be negative"):
        _view(age_ms=-1)


def test_a_zero_age_is_accepted() -> None:
    assert _view(age_ms=0).age_ms == 0


def test_a_zero_priced_bid_is_a_present_level_not_a_missing_side() -> None:
    view = _assemble(levels_bid=(_level(0),), levels_ask=())

    assert view.best_bid == 0
    assert view.best_bid is not None
    assert view.best_ask is None
    assert view.status is BookStatus.INCOMPLETE
    assert view.reason is ReasonCode.MISSING_SIDE


def test_a_zero_bid_beside_a_live_ask_keeps_the_book_live() -> None:
    view = _assemble(levels_bid=(_level(0),), levels_ask=(_level(500_000),))

    assert view.best_bid == 0
    assert view.best_ask == 500_000
    assert view.status is BookStatus.LIVE
    assert view.reason is None
    assert view.crossed is False


def test_a_delta_side_must_be_bid_or_ask() -> None:
    with pytest.raises(ValidationError):
        BookDelta(
            venue="kalshi",
            market_id="KXTEST-24DEC-ALPHA",
            side=cast(Any, "BOTH"),
            price_micros=450_000,
            qty_micros=1,
            qty_basis=QtyBasis.CONTRACT,
            ts_recv_ms=0,
        )


def test_a_delta_may_not_carry_a_negative_quantity() -> None:
    with pytest.raises(ValidationError):
        BookDelta(
            venue="kalshi",
            market_id="KXTEST-24DEC-ALPHA",
            side="bid",
            price_micros=450_000,
            qty_micros=-1,
            qty_basis=QtyBasis.CONTRACT,
            ts_recv_ms=0,
        )


def test_a_view_built_without_an_age_basis_defaults_to_the_venue_clock() -> None:
    assert _view().age_basis == "VENUE"


def test_assemble_view_defaults_to_the_venue_basis() -> None:
    view = _assemble(ts_exchange_ms=1_000, ts_recv_ms=1_200, now_ms=1_500)

    assert view.age_basis == "VENUE"
    assert view.age_ms == 500


def test_a_payload_with_no_venue_timestamp_is_unverifiable_by_default() -> None:
    view = _assemble(ts_exchange_ms=None, ts_recv_ms=1_200, now_ms=1_500)

    assert view.reason is ReasonCode.AGE_UNVERIFIABLE
    assert view.age_ms is None
    assert view.status is BookStatus.LIVE


def test_an_explicit_receive_basis_still_measures_a_transport_age() -> None:
    view = _assemble(age_basis="RECEIVE", ts_exchange_ms=None, ts_recv_ms=1_200, now_ms=1_500)

    assert view.age_basis == "RECEIVE"
    assert view.age_ms == 300
    assert view.reason is None
