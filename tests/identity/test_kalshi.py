"""Plan Task 3: the pure Kalshi identity resolver over inline REST payloads."""

from typing import Any

import pytest

from pme.contracts.enums import GroupRole, GroupSemantics, MarketStatus
from pme.contracts.identity import (
    IdentityOutcome,
    IdentityReason,
    MarketIdentity,
    UnresolvedIdentity,
    VenueEventIdentity,
    VenueSeriesIdentity,
)
from pme.identity.groups import GroupRule
from pme.identity.kalshi import one_yes, resolve_event, resolve_market, resolve_series

VENUE = "kalshi"
EVENT_ID = "KX-EVT-1"
SERIES_ID = "KX-SERIES-1"
WHOLE = GroupRule(
    group_role=GroupRole.WHOLE,
    group_cardinality=1,
    group_semantics=GroupSemantics.INDEPENDENT,
)
MEMBER_2_ONE_YES = GroupRule(
    group_role=GroupRole.MEMBER,
    group_cardinality=2,
    group_semantics=GroupSemantics.ONE_YES,
)

_ABSENT = object()


def kalshi_market(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "ticker": "KX-1",
        "event_ticker": EVENT_ID,
        "market_type": "binary",
        "status": "active",
    }
    payload.update(overrides)
    return payload


def without(payload: dict[str, Any], key: str) -> dict[str, Any]:
    copy = dict(payload)
    copy.pop(key, None)
    return copy


def resolved(
    payload: dict[str, Any],
    *,
    group: GroupRule = WHOLE,
    venue_event_id: str | None = EVENT_ID,
    venue_series_id: str | None = SERIES_ID,
) -> MarketIdentity:
    result = resolve_market(
        payload,
        venue_event_id=venue_event_id,
        venue_series_id=venue_series_id,
        group=group,
    )
    assert isinstance(result, MarketIdentity), f"expected a resolved market, got {result!r}"
    return result


def unresolved(payload: dict[str, Any], *, group: GroupRule = WHOLE) -> UnresolvedIdentity:
    result = resolve_market(
        payload,
        venue_event_id=EVENT_ID,
        venue_series_id=SERIES_ID,
        group=group,
    )
    assert isinstance(result, UnresolvedIdentity), f"expected an unresolved market, got {result!r}"
    assert result.venue == VENUE
    assert result.detail, "an unresolved record carries a non-empty detail"
    return result


# ------------------------------------------------------------------ a resolvable market


def test_a_binary_active_market_resolves_every_identity_field() -> None:
    market = resolved(kalshi_market())

    assert market.venue == VENUE
    assert market.venue_market_id == "KX-1"
    assert market.market_id == "kalshi:KX-1"
    assert market.venue_event_id == EVENT_ID
    assert market.venue_series_id == SERIES_ID
    assert market.market_type == "binary"
    assert market.status is MarketStatus.ACTIVE
    assert market.question_id is None
    assert market.neg_risk_market_id is None
    assert market.neg_risk_request_id is None


def test_kalshi_outcomes_are_fixed_yes_no_with_no_token_or_condition_id() -> None:
    market = resolved(kalshi_market())

    assert market.outcomes == (
        IdentityOutcome(index=0, label="YES"),
        IdentityOutcome(index=1, label="NO"),
    )
    assert len(market.outcomes) == 2
    assert all(outcome.token_id is None for outcome in market.outcomes)
    assert all(outcome.condition_id is None for outcome in market.outcomes)


def test_a_market_with_no_event_or_series_id_keeps_both_null() -> None:
    market = resolved(kalshi_market(), venue_event_id=None, venue_series_id=None)

    assert market.venue_event_id is None
    assert market.venue_series_id is None


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("active", MarketStatus.ACTIVE),
        ("closed", MarketStatus.CLOSED),
        ("determined", MarketStatus.RESOLVED),
        ("finalized", MarketStatus.RESOLVED),
    ],
)
def test_kalshi_status_map(raw: str, expected: MarketStatus) -> None:
    assert resolved(kalshi_market(status=raw)).status is expected


def test_group_values_come_from_the_passed_group_rule() -> None:
    market = resolved(kalshi_market(), group=MEMBER_2_ONE_YES)

    assert market.group_role is GroupRole.MEMBER
    assert market.group_cardinality == 2
    assert market.group_semantics is GroupSemantics.ONE_YES

    whole = resolved(kalshi_market(), group=WHOLE)
    assert whole.group_role is GroupRole.WHOLE
    assert whole.group_cardinality == 1
    assert whole.group_semantics is GroupSemantics.INDEPENDENT


# ------------------------------------------------------------------ market type and combos


def test_a_scalar_market_type_is_scalar_market() -> None:
    assert unresolved(kalshi_market(market_type="scalar")).reason is IdentityReason.SCALAR_MARKET


@pytest.mark.parametrize("market_type", [_ABSENT, None, "", "range", "BINARY", "binary "])
def test_any_non_binary_or_absent_market_type_is_scalar_market(market_type: Any) -> None:
    payload = kalshi_market()
    if market_type is _ABSENT:
        payload = without(payload, "market_type")
    else:
        payload["market_type"] = market_type

    assert unresolved(payload).reason is IdentityReason.SCALAR_MARKET


def test_a_binary_market_with_a_collection_ticker_is_combo_market() -> None:
    payload = kalshi_market(mve_collection_ticker="KX-MVE-1")

    assert payload["market_type"] == "binary"
    assert unresolved(payload).reason is IdentityReason.COMBO_MARKET


def test_the_combo_check_beats_the_market_type_check() -> None:
    payload = kalshi_market(market_type="scalar", mve_collection_ticker="KX-MVE-1")

    assert unresolved(payload).reason is IdentityReason.COMBO_MARKET


def test_a_binary_market_with_an_empty_collection_ticker_resolves() -> None:
    market = resolved(kalshi_market(mve_collection_ticker=""))

    assert market.market_id == "kalshi:KX-1"


def test_a_binary_market_with_a_null_collection_ticker_resolves() -> None:
    market = resolved(kalshi_market(mve_collection_ticker=None))

    assert market.market_id == "kalshi:KX-1"


# ------------------------------------------------------------------ key and lifecycle


@pytest.mark.parametrize("status", [_ABSENT, None, "", "bogus", "ACTIVE", "Active", 1])
def test_an_unknown_or_missing_status_resolves_to_none(status: Any) -> None:
    payload = kalshi_market()
    if status is _ABSENT:
        payload = without(payload, "status")
    else:
        payload["status"] = status

    result = resolve_market(
        payload, venue_event_id=EVENT_ID, venue_series_id=SERIES_ID, group=WHOLE
    )

    assert result is None


@pytest.mark.parametrize("ticker", [_ABSENT, None, "", 7, ["KX-1"]])
def test_a_missing_or_unusable_ticker_resolves_to_none(ticker: Any) -> None:
    payload = kalshi_market()
    if ticker is _ABSENT:
        payload = without(payload, "ticker")
    else:
        payload["ticker"] = ticker

    result = resolve_market(
        payload, venue_event_id=EVENT_ID, venue_series_id=SERIES_ID, group=WHOLE
    )

    assert result is None


# ------------------------------------------------------------------ resolve_event


def test_a_kalshi_event_resolves_ticker_series_title_and_category() -> None:
    event = resolve_event(
        {
            "event_ticker": "KX-EVT-1",
            "series_ticker": "KX-SERIES-1",
            "title": "Event title",
            "category": "Economics",
            "mutually_exclusive": True,
            "collateral_return_type": "MECNET",
        }
    )

    assert event == VenueEventIdentity(
        venue=VENUE,
        venue_id="KX-EVT-1",
        series_id="KX-SERIES-1",
        title="Event title",
        category="Economics",
        enable_neg_risk=None,
        neg_risk_augmented=None,
        mutually_exclusive=True,
        collateral_return_type="MECNET",
    )


def test_kalshi_events_never_carry_polymarket_neg_risk_flags() -> None:
    event = resolve_event(
        {"event_ticker": "KX-EVT-1", "enable_neg_risk": True, "neg_risk_augmented": True}
    )

    assert event is not None
    assert event.enable_neg_risk is None
    assert event.neg_risk_augmented is None


@pytest.mark.parametrize("series_ticker", ["", None, _ABSENT])
def test_an_empty_or_absent_series_ticker_becomes_none(series_ticker: Any) -> None:
    payload: dict[str, Any] = {"event_ticker": "KX-EVT-1"}
    if series_ticker is not _ABSENT:
        payload["series_ticker"] = series_ticker

    event = resolve_event(payload)

    assert event is not None
    assert event.series_id is None


@pytest.mark.parametrize("collateral", ["MECNET", "MECNET ", "mecnet", "NONE"])
def test_collateral_return_type_is_kept_verbatim_when_non_empty(collateral: str) -> None:
    event = resolve_event({"event_ticker": "KX-EVT-1", "collateral_return_type": collateral})

    assert event is not None
    assert event.collateral_return_type == collateral


@pytest.mark.parametrize("collateral", ["", None])
def test_an_empty_or_null_collateral_return_type_becomes_none(collateral: Any) -> None:
    event = resolve_event({"event_ticker": "KX-EVT-1", "collateral_return_type": collateral})

    assert event is not None
    assert event.collateral_return_type is None


@pytest.mark.parametrize("raw", [True, False, "true", 1, None, ["true"]])
def test_mutually_exclusive_is_kept_only_when_it_is_a_json_boolean(raw: Any) -> None:
    event = resolve_event({"event_ticker": "KX-EVT-1", "mutually_exclusive": raw})

    assert event is not None
    expected = raw if isinstance(raw, bool) else None
    assert event.mutually_exclusive is expected


def test_an_event_without_title_or_category_keeps_an_empty_title_and_null_category() -> None:
    event = resolve_event({"event_ticker": "KX-EVT-1"})

    assert event is not None
    assert event.title == ""
    assert event.category is None
    assert event.mutually_exclusive is None
    assert event.collateral_return_type is None


@pytest.mark.parametrize("payload", [[], "event", 5, None, True])
def test_a_non_object_kalshi_event_payload_resolves_to_none(payload: Any) -> None:
    assert resolve_event(payload) is None


@pytest.mark.parametrize(
    "payload", [{}, {"title": "no ticker"}, {"event_ticker": ""}, {"event_ticker": None}]
)
def test_a_kalshi_event_without_a_usable_ticker_resolves_to_none(
    payload: dict[str, Any],
) -> None:
    assert resolve_event(payload) is None


# ------------------------------------------------------------------ resolve_series


def test_a_kalshi_series_resolves_ticker_title_category_and_frequency() -> None:
    series = resolve_series(
        {
            "ticker": "KX-SERIES-1",
            "title": "Series title",
            "category": "Weather",
            "frequency": "daily",
        }
    )

    assert series == VenueSeriesIdentity(
        venue=VENUE,
        venue_id="KX-SERIES-1",
        title="Series title",
        category="Weather",
        frequency="daily",
        market_type=None,
    )


def test_a_kalshi_series_market_type_is_none_even_when_the_payload_sets_it() -> None:
    series = resolve_series({"ticker": "KX-SERIES-1", "market_type": "binary", "title": "S"})

    assert series is not None
    assert series.market_type is None


@pytest.mark.parametrize("ticker", [_ABSENT, None, "", 3])
def test_a_kalshi_series_without_a_usable_ticker_resolves_to_none(ticker: Any) -> None:
    payload = {"title": "S"}
    if ticker is not _ABSENT:
        payload["ticker"] = ticker

    assert resolve_series(payload) is None


@pytest.mark.parametrize("payload", [[], "series", 5, None])
def test_a_non_object_kalshi_series_payload_resolves_to_none(payload: Any) -> None:
    assert resolve_series(payload) is None


# ------------------------------------------------------------------ one_yes


def kalshi_event(**fields: Any) -> VenueEventIdentity:
    payload: dict[str, Any] = {"event_ticker": "KX-EVT-1", **fields}
    event = resolve_event(payload)
    assert event is not None
    return event


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        ({"collateral_return_type": "MECNET"}, True),
        ({"collateral_return_type": "MECNET", "mutually_exclusive": False}, True),
        ({"mutually_exclusive": True}, True),
        ({"mutually_exclusive": True, "collateral_return_type": "NONE"}, True),
        ({"collateral_return_type": "MECNET ", "mutually_exclusive": False}, False),
        ({"collateral_return_type": "mecnet", "mutually_exclusive": False}, False),
        ({"collateral_return_type": "NONE", "mutually_exclusive": False}, False),
        ({}, False),
    ],
)
def test_one_yes_is_mecnet_or_mutually_exclusive(fields: dict[str, Any], expected: bool) -> None:
    assert one_yes(event=kalshi_event(**fields)) is expected
