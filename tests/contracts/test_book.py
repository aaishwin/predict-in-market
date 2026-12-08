"""Order-book ordering, absent sides and age (anchor lines 81-82, 48, 565, 968).

The oracle for every assertion here is the anchor, not `src/pme/contracts/book.py`:
the module says best-last ordering and "an absent side yields None, never 0", and
these tests recompute that independently from the fixture bytes.

Three of the fixtures are doc-derived, not captured: no Kalshi response exists in
this repository (see `tests/venues/polymarket/fixtures/_provenance.yaml`,
`missing: Kalshi order book`). Each fixture file carries its own provenance block
saying so, and every fixture-driven test below reads the raw `[price, qty]` pairs
itself rather than trusting a helper that could mirror the implementation.
"""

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

# The strategy is fixed by the brief so the generated space is the same across
# runs: prices in 0..1_000_000 micros, distinct per side (a real ladder has one
# level per price), up to 50 levels.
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
    """Turn the venue's raw `[price, qty]` pairs into levels, keeping the order."""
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
    """Anchor line 48: ask_yes = 1 - best_no_bid, in integer micros."""
    best_no_bid = best(no_bids)
    assert best_no_bid is not None, "the fixture's `no` side must carry at least one bid"
    return MICROS_PER_UNIT - best_no_bid


# --- Property A: the two documented orderings ---------------------------------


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


# --- Property B: idempotence --------------------------------------------------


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


# --- Property C: best() of a normalized bid side ------------------------------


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


# --- Property D: is_crossed ---------------------------------------------------


# `is_crossed` is NOT argument-symmetric, and it must not be: a bid and an ask are
# different roles, so swapping them asks a different question. The brief for this
# file asked for `is_crossed(a, b) == is_crossed(b, a)`, and `book.py`'s own
# docstring says "symmetric in its arguments". Both claims are false for this
# signature and the counterexample below is one line: is_crossed(0, 1) is False
# while is_crossed(1, 0) is True. The property that actually holds is tested here.


def test_is_crossed_is_not_argument_symmetric_because_the_two_sides_are_roles() -> None:
    assert is_crossed(0, 1) is False
    assert is_crossed(1, 0) is True


@given(bid=price_or_none, ask=price_or_none)
def test_is_crossed_is_false_in_either_order_when_a_side_is_missing(
    bid: int | None, ask: int | None
) -> None:
    # This is the only sense in which the docstring's "symmetric" holds: an absent
    # side is an absence, whichever argument it arrives in.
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


# --- Structural refusals on a level ------------------------------------------


def test_a_price_above_one_unit_is_refused() -> None:
    with pytest.raises(ValidationError):
        BookLevel(price_micros=1_000_001, qty_micros=1, qty_basis=QtyBasis.CONTRACT)


def test_a_negative_price_is_refused() -> None:
    with pytest.raises(ValidationError):
        BookLevel(price_micros=-1, qty_micros=1, qty_basis=QtyBasis.CONTRACT)


def test_a_string_price_is_refused() -> None:
    # Strict int: a lax field turns "420000" into 420000, a price nobody published.
    with pytest.raises(ValidationError):
        BookLevel(price_micros=cast(Any, "420000"), qty_micros=1, qty_basis=QtyBasis.CONTRACT)


def test_a_view_with_no_bid_levels_may_not_claim_a_best_bid() -> None:
    with pytest.raises(ValidationError):
        _view(levels_bid=(), best_bid=0)


def test_a_view_with_no_ask_levels_may_not_claim_a_best_ask() -> None:
    with pytest.raises(ValidationError):
        _view(levels_ask=(), best_ask=0)


# --- The crossed flag follows the prices (anchor lines 318, 565) -------------
# A flag that disagrees with the prices is a contradictory book: the row-level
# guard reads the flag, so a wrong flag stores an unflagged crossed book and
# L1-L4 price it. Every case below supplies levels, so the only validator that
# may fire is the crossed one.


def _level(price_micros: int) -> BookLevel:
    return BookLevel(price_micros=price_micros, qty_micros=1, qty_basis=QtyBasis.CONTRACT)


def _sided(best_bid: int | None, best_ask: int | None, **overrides: Any) -> BookView:
    """A view whose ladders agree with the best prices, so only `crossed` can offend."""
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
    # Equal prices cross: is_crossed is bid >= ask, so 500_000/500_000 is crossed
    # and a False flag is a contradiction.
    with pytest.raises(ValidationError, match="crossed contradicts"):
        _sided(500_000, 500_000, crossed=False)
    assert _sided(500_000, 500_000, crossed=True).crossed is True


def test_a_missing_side_cannot_be_flagged_crossed() -> None:
    # A missing side is an absence, not a crossing (is_crossed is False when a
    # side is unknown), so crossed=True with one side absent is refused.
    with pytest.raises(ValidationError, match="crossed contradicts"):
        _sided(450_000, None, crossed=True)
    assert _sided(450_000, None).crossed is False


# --- The levels are the source of truth, so a benign scalar cannot hide one ---
# Anchor line 318 makes a crossed book a row-level guard for L1-L4. The four
# fields (two bests, the flag, the ladder) carry one fact, so a book that arrives
# through `model_validate` of a stored row can carry a plausible `best_ask` beside
# a crossed ladder. Previously reproduced: only the flag was checked, so that book
# constructed with crossed=False and the guard read a false flag.


def test_a_benign_best_ask_beside_a_crossed_ladder_is_refused() -> None:
    """Declared best_bid/best_ask of 450_000/500_000 is uncrossed; the ladder says otherwise.

    `levels_ask`'s best is 400_000, below the declared 450_000 bid, so the book is
    crossed. The declared 500_000 ask is the plausible-looking scalar the old
    validator never compared against the ladder.
    """
    with pytest.raises(ValidationError, match="contradicts"):
        _view(
            levels_bid=(_level(450_000),),
            levels_ask=(_level(400_000),),
            best_bid=450_000,
            best_ask=500_000,
            crossed=False,
        )


def test_a_crossed_ladder_with_a_false_crossed_flag_is_refused() -> None:
    """Even with bests that agree with the ladder, crossed=False is a contradiction.

    This is the case the flag-only check had to reject and the pre-fix validator
    let through once the ladder was the crossed side rather than the scalar.
    """
    with pytest.raises(ValidationError, match="crossed contradicts"):
        _view(
            levels_bid=(_level(450_000),),
            levels_ask=(_level(400_000),),
            best_bid=450_000,
            best_ask=400_000,
            crossed=False,
        )


def test_a_declared_best_bid_that_contradicts_the_ladder_is_refused() -> None:
    """The ladder's bid best is 450_000; a declared 400_000 is a different book."""
    with pytest.raises(ValidationError, match="best_bid"):
        _view(
            levels_bid=(_level(450_000),),
            levels_ask=(_level(500_000),),
            best_bid=400_000,
            best_ask=500_000,
            crossed=False,
        )


def test_consistent_crossed_levels_with_a_true_flag_construct() -> None:
    """A real crossed book is accepted: the guard refuses contradictions, not crossings."""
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


# --- Kalshi fixture: best is the LAST element, not the first -----------------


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
        # Reading [0] is the bug this fixture exists to catch.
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


# --- Kalshi fixture: an empty side is an absence, never a zero ---------------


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
    # 0 is the failure this fixture pins: it would price as a free leg and
    # fabricate an edge (anchor line 565: an absent side yields None, never 0).
    assert view.best_bid != 0
    assert view.status is BookStatus.INCOMPLETE
    assert view.reason is ReasonCode.MISSING_SIDE
    assert view.best_ask == 700_000
    assert view.crossed is False


# --- Kalshi fixture: a crossed book is flagged -------------------------------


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


# --- Age is measured against a supplied clock --------------------------------


def test_age_ms_is_measured_from_receive_time_under_the_receive_basis() -> None:
    """`RECEIVE` is opt-in, not the default: D-07 says receive time is not an age."""
    view = _assemble(age_basis="RECEIVE", ts_exchange_ms=1_000, ts_recv_ms=1_200, now_ms=1_500)
    assert view.age_basis == "RECEIVE"
    assert view.age_ms == 1_500 - 1_200


def test_age_ms_is_measured_from_the_venue_timestamp_by_default() -> None:
    """The default basis is the venue's own clock, so no caller has to remember it."""
    view = _assemble(ts_exchange_ms=1_000, ts_recv_ms=1_200, now_ms=1_500)
    assert view.age_basis == "VENUE"
    assert view.age_ms == 1_500 - 1_000


def test_age_ms_is_measured_from_the_venue_timestamp_under_the_venue_basis() -> None:
    view = _assemble(age_basis="VENUE", ts_exchange_ms=1_000, ts_recv_ms=1_200, now_ms=1_500)
    assert view.age_ms == 1_500 - 1_000


def test_age_ms_is_none_when_no_clock_is_supplied() -> None:
    view = _assemble(now_ms=None)
    assert view.age_ms is None


# Anchor line 164: an age is only meaningful with the clock it was measured
# against, and a book the engine cannot price is not LIVE whoever says so. The
# five branches are a precedence list, so each case is run through the whole
# function and the *first* branch that matches is what must come out. Every case
# supplies a clock unless the case is about a missing one, so a case that only
# passes because `now_ms` was `None` cannot hide here.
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
    """A negative age passes `age <= 5 s`, so it must never reach a row (anchor line 168)."""
    with pytest.raises(ValidationError, match="age_ms must not be negative"):
        _view(age_ms=-1)


def test_a_zero_age_is_accepted() -> None:
    """`0` is a fresh book, not the same thing as an absent age."""
    assert _view(age_ms=0).age_ms == 0


# --- A zero price is a price, not an absent side (anchor line 565) -----------
# The whole distinction is `None` versus `0`. A zero bid is a real level a venue
# can publish; treating it as absent is one bug, and treating an absent side as
# `0` is the other. Only the second fabricates a free leg.


def test_a_zero_priced_bid_is_a_present_level_not_a_missing_side() -> None:
    """best_bid is `0` and the book is INCOMPLETE because the *ask* side is absent."""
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


# --- BookDelta: shape only ---------------------------------------------------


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


# `apply` does not exist: applying deltas, gap detection and the staleness state
# machine are phase 14 (book.py module docstring). Nothing here mutates a book.


# --- the default age basis is the venue's clock, not the transport's (audit finding 2) ----
# D-07 (anchor line 164): receive time is not an age. A `RECEIVE` default let a payload with
# no venue timestamp carry a transport age, and a transport age is small, so it passed every
# freshness gate the venue's own silence should have failed.


def test_a_view_built_without_an_age_basis_defaults_to_the_venue_clock() -> None:
    """The default is the refusal-safe basis: omitting the field must not create a RECEIVE age.

    A writer that forgets the column would otherwise store `RECEIVE` and the book would read
    fresh for the length of the transport hop, whatever the venue said.
    """
    assert _view().age_basis == "VENUE"


def test_assemble_view_defaults_to_the_venue_basis() -> None:
    """`assemble_view` and `BookView` must agree on one default, or the pair disagrees."""
    view = _assemble(ts_exchange_ms=1_000, ts_recv_ms=1_200, now_ms=1_500)

    assert view.age_basis == "VENUE"
    assert view.age_ms == 500


def test_a_payload_with_no_venue_timestamp_is_unverifiable_by_default() -> None:
    """The finding, end to end: no `age_basis` passed, no venue timestamp, so no age.

    Pre-fix this call returned `age_basis='RECEIVE'`, `age_ms=now - ts_recv_ms` and no
    reason code, which is a silently fresh book measured against the wrong clock.
    """
    view = _assemble(ts_exchange_ms=None, ts_recv_ms=1_200, now_ms=1_500)

    assert view.reason is ReasonCode.AGE_UNVERIFIABLE
    assert view.age_ms is None
    assert view.status is BookStatus.LIVE


def test_an_explicit_receive_basis_still_measures_a_transport_age() -> None:
    """The opt-in path is unchanged: `RECEIVE` measures from the receive time, by request."""
    view = _assemble(age_basis="RECEIVE", ts_exchange_ms=None, ts_recv_ms=1_200, now_ms=1_500)

    assert view.age_basis == "RECEIVE"
    assert view.age_ms == 300
    assert view.reason is None
