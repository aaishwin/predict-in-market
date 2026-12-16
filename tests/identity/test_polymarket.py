"""Plan Task 3: the pure Polymarket identity resolver over inline Gamma payloads."""

from collections.abc import Mapping
from typing import Any

import pytest

from pme.contracts.enums import GroupRole, GroupSemantics, MarketStatus
from pme.contracts.identity import (
    IdentityOutcome,
    IdentityReason,
    MarketIdentity,
    UnresolvedIdentity,
    VenueEventIdentity,
)
from pme.identity.groups import GroupRule
from pme.identity.polymarket import (
    member_market_ids,
    one_yes,
    resolve_event,
    resolve_market,
)

VENUE = "polymarket"
EVENT_ID = "evt-1"
WHOLE = GroupRule(
    group_role=GroupRole.WHOLE,
    group_cardinality=1,
    group_semantics=GroupSemantics.INDEPENDENT,
)
MEMBER_3_ONE_YES = GroupRule(
    group_role=GroupRole.MEMBER,
    group_cardinality=3,
    group_semantics=GroupSemantics.ONE_YES,
)

_ABSENT = object()


def v1_market(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "id": "m1",
        "version": "v1",
        "clobTokenIds": '["tok-yes", "tok-no"]',
        "outcomes": '["Yes", "No"]',
        "closed": False,
        "conditionId": "0xcond",
    }
    payload.update(overrides)
    return payload


def without(payload: Mapping[str, Any], key: str) -> dict[str, Any]:
    copy = dict(payload)
    copy.pop(key, None)
    return copy


def resolved(
    payload: Mapping[str, Any], *, group: GroupRule = WHOLE, venue_event_id: str = EVENT_ID
) -> MarketIdentity:
    result = resolve_market(payload, venue_event_id=venue_event_id, group=group)
    assert isinstance(result, MarketIdentity), f"expected a resolved market, got {result!r}"
    return result


def unresolved(
    payload: Mapping[str, Any], *, group: GroupRule = WHOLE, venue_event_id: str = EVENT_ID
) -> UnresolvedIdentity:
    result = resolve_market(payload, venue_event_id=venue_event_id, group=group)
    assert isinstance(result, UnresolvedIdentity), f"expected an unresolved market, got {result!r}"
    assert result.venue == VENUE
    assert result.venue_market_id == payload["id"]
    assert result.detail, "an unresolved record carries a non-empty detail"
    return result


# ------------------------------------------------------------------ a resolvable market


def test_a_v1_market_resolves_every_identity_field() -> None:
    market = resolved(v1_market(), venue_event_id=EVENT_ID)

    assert market.venue == VENUE
    assert market.venue_market_id == "m1"
    assert market.market_id == "polymarket:m1"
    assert market.venue_event_id == EVENT_ID
    assert market.venue_series_id is None
    assert market.market_type == "binary"
    assert market.status is MarketStatus.ACTIVE
    assert market.outcomes == (
        IdentityOutcome(index=0, label="Yes", token_id="tok-yes", condition_id="0xcond"),
        IdentityOutcome(index=1, label="No", token_id="tok-no", condition_id="0xcond"),
    )


def test_the_market_condition_id_is_stored_on_both_outcome_rows() -> None:
    market = resolved(v1_market(conditionId="0xdeadbeef"))

    assert [outcome.condition_id for outcome in market.outcomes] == ["0xdeadbeef", "0xdeadbeef"]
    assert [outcome.token_id for outcome in market.outcomes] == ["tok-yes", "tok-no"]
    assert [outcome.label for outcome in market.outcomes] == ["Yes", "No"]
    assert [outcome.index for outcome in market.outcomes] == [0, 1]


def test_question_and_neg_risk_ids_are_stored_verbatim() -> None:
    payload = v1_market(
        questionID=" QID-1/AbC ",
        negRiskMarketID="NRM-7",
        negRiskRequestID="NRR-42",
    )

    market = resolved(payload)

    assert market.question_id == " QID-1/AbC "
    assert market.neg_risk_market_id == "NRM-7"
    assert market.neg_risk_request_id == "NRR-42"


def test_absent_question_and_neg_risk_ids_are_none() -> None:
    market = resolved(v1_market())

    assert market.question_id is None
    assert market.neg_risk_market_id is None
    assert market.neg_risk_request_id is None


def test_a_non_string_question_or_neg_risk_id_is_none() -> None:
    market = resolved(v1_market(questionID=17, negRiskMarketID=["nope"], negRiskRequestID=None))

    assert market.question_id is None
    assert market.neg_risk_market_id is None
    assert market.neg_risk_request_id is None


@pytest.mark.parametrize(
    ("closed", "expected"), [(False, MarketStatus.ACTIVE), (True, MarketStatus.CLOSED)]
)
def test_status_comes_from_the_closed_flag(closed: bool, expected: MarketStatus) -> None:
    assert resolved(v1_market(closed=closed)).status is expected


def test_group_values_come_from_the_passed_group_rule() -> None:
    market = resolved(v1_market(), group=MEMBER_3_ONE_YES)

    assert market.group_role is GroupRole.MEMBER
    assert market.group_cardinality == 3
    assert market.group_semantics is GroupSemantics.ONE_YES

    whole = resolved(v1_market(), group=WHOLE)
    assert whole.group_role is GroupRole.WHOLE
    assert whole.group_cardinality == 1
    assert whole.group_semantics is GroupSemantics.INDEPENDENT


# ------------------------------------------------------------------ token id versions


def test_a_v2_market_whose_clob_token_ids_are_null_resolves_from_position_ids() -> None:
    payload = v1_market(
        version="v2",
        clobTokenIds=None,
        positionIds=["pos-yes", "pos-no"],
    )

    market = resolved(payload)

    assert [outcome.token_id for outcome in market.outcomes] == ["pos-yes", "pos-no"]
    assert [outcome.condition_id for outcome in market.outcomes] == ["0xcond", "0xcond"]


def test_a_v2_market_without_position_ids_is_token_ids_missing() -> None:
    payload = without(v1_market(version="v2", clobTokenIds=None), "positionIds")

    assert unresolved(payload).reason is IdentityReason.TOKEN_IDS_MISSING


def test_a_v2_market_with_null_position_ids_is_token_ids_missing() -> None:
    payload = v1_market(version="v2", clobTokenIds=None, positionIds=None)

    assert unresolved(payload).reason is IdentityReason.TOKEN_IDS_MISSING


@pytest.mark.parametrize(
    "raw",
    [
        "[]",
        '["a"]',
        "not json",
        "[1, 2]",
        '["a", "b", "c"]',
        '["a", ""]',
        "null",
        "{}",
        "",
        '["a", 2]',
    ],
)
def test_a_malformed_clob_token_ids_string_is_token_ids_invalid(raw: str) -> None:
    assert unresolved(v1_market(clobTokenIds=raw)).reason is IdentityReason.TOKEN_IDS_INVALID


def test_an_absent_version_is_token_ids_invalid() -> None:
    payload = without(v1_market(), "version")

    assert unresolved(payload).reason is IdentityReason.TOKEN_IDS_INVALID


@pytest.mark.parametrize("version", [None, "", "v3", "V1", 1, True, ["v1"]])
def test_an_unknown_version_is_token_ids_invalid(version: Any) -> None:
    assert unresolved(v1_market(version=version)).reason is IdentityReason.TOKEN_IDS_INVALID


# ------------------------------------------------------------------ outcomes


@pytest.mark.parametrize(
    "outcomes",
    [
        '["Yes", "No", "Maybe"]',
        '["Yes"]',
        "not json",
        "[1, 2]",
        "[true, false]",
        '[null, "No"]',
        '[2, "No"]',
        '{"Yes": 1}',
        "null",
        None,
    ],
)
def test_outcomes_that_are_not_two_labels_are_outcomes_not_binary(outcomes: Any) -> None:
    assert unresolved(v1_market(outcomes=outcomes)).reason is IdentityReason.OUTCOMES_NOT_BINARY


def test_an_absent_outcomes_key_is_outcomes_not_binary() -> None:
    payload = without(v1_market(), "outcomes")

    assert unresolved(payload).reason is IdentityReason.OUTCOMES_NOT_BINARY


@pytest.mark.parametrize("outcomes", ['["Yes", ""]', '["", "No"]'])
def test_an_empty_label_is_outcomes_not_binary(outcomes: str) -> None:
    assert unresolved(v1_market(outcomes=outcomes)).reason is IdentityReason.OUTCOMES_NOT_BINARY


# ------------------------------------------------------------------ market type


@pytest.mark.parametrize("market_type", [_ABSENT, None, "normal", "binary"])
def test_absent_null_normal_or_binary_market_type_resolves_as_binary(market_type: Any) -> None:
    payload = v1_market()
    if market_type is _ABSENT:
        payload = without(payload, "marketType")
    else:
        payload["marketType"] = market_type

    market = resolved(payload)

    assert market.market_type == "binary"


@pytest.mark.parametrize("market_type", ["scalar", "range", "multi", "BINARY", "binary_or_scalar"])
def test_any_other_market_type_is_scalar_market(market_type: str) -> None:
    assert unresolved(v1_market(marketType=market_type)).reason is IdentityReason.SCALAR_MARKET


# ------------------------------------------------------------------ key and lifecycle


def test_a_market_payload_with_no_id_resolves_to_none() -> None:
    assert resolve_market(without(v1_market(), "id"), venue_event_id=EVENT_ID, group=WHOLE) is None


@pytest.mark.parametrize("market_id", ["", None, 5, ["m1"]])
def test_a_market_payload_with_an_unusable_id_resolves_to_none(market_id: Any) -> None:
    payload = v1_market(id=market_id)

    assert resolve_market(payload, venue_event_id=EVENT_ID, group=WHOLE) is None


@pytest.mark.parametrize("closed", [_ABSENT, None, "false", "true", 0, 1, ["false"]])
def test_a_market_with_an_unreadable_lifecycle_resolves_to_none(closed: Any) -> None:
    payload = v1_market()
    if closed is _ABSENT:
        payload = without(payload, "closed")
    else:
        payload["closed"] = closed

    assert resolve_market(payload, venue_event_id=EVENT_ID, group=WHOLE) is None


# ------------------------------------------------------------------ resolve_event


def test_a_polymarket_event_resolves_id_title_category_and_flags() -> None:
    event = resolve_event(
        {
            "id": "e1",
            "title": "Championship",
            "category": "Sports",
            "enableNegRisk": True,
            "negRiskAugmented": False,
        }
    )

    assert event == VenueEventIdentity(
        venue=VENUE,
        venue_id="e1",
        series_id=None,
        title="Championship",
        category="Sports",
        enable_neg_risk=True,
        neg_risk_augmented=False,
        mutually_exclusive=None,
        collateral_return_type=None,
    )


def test_an_event_without_a_title_or_category_keeps_an_empty_title_and_null_category() -> None:
    event = resolve_event({"id": "e1"})

    assert event is not None
    assert event.title == ""
    assert event.category is None
    assert event.enable_neg_risk is None
    assert event.neg_risk_augmented is None


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (True, True),
        (False, False),
        ("true", None),
        ("false", None),
        (1, None),
        (0, None),
        (None, None),
        (["true"], None),
    ],
)
def test_event_flags_are_kept_only_when_they_are_json_booleans(raw: Any, expected: Any) -> None:
    event = resolve_event({"id": "e1", "enableNegRisk": raw, "negRiskAugmented": raw})

    assert event is not None
    assert event.enable_neg_risk is expected
    assert event.neg_risk_augmented is expected


def test_absent_event_flags_are_none() -> None:
    event = resolve_event({"id": "e1"})

    assert event is not None
    assert event.enable_neg_risk is None
    assert event.neg_risk_augmented is None


@pytest.mark.parametrize("payload", [[], "event", 5, None, True])
def test_a_non_object_event_payload_resolves_to_none(payload: Any) -> None:
    assert resolve_event(payload) is None


@pytest.mark.parametrize("payload", [{}, {"title": "no id"}, {"id": ""}, {"id": None}, {"id": 7}])
def test_an_event_without_a_usable_id_resolves_to_none(payload: dict[str, Any]) -> None:
    assert resolve_event(payload) is None


# ------------------------------------------------------------------ member_market_ids


def test_member_market_ids_reads_nested_ids_in_order_and_skips_unusable_entries() -> None:
    event = {
        "id": "e1",
        "markets": [
            {"id": "a"},
            "not-an-object",
            {"id": "b"},
            {"title": "no id"},
            {"id": ""},
            {"id": None},
            {"id": 7},
            {"id": "c"},
            None,
        ],
    }

    assert member_market_ids(event) == ("a", "b", "c")


def test_member_market_ids_drops_a_repeated_listing_keeping_first_seen_order() -> None:
    event = {"id": "e1", "markets": [{"id": "a"}, {"id": "b"}, {"id": "a"}]}

    assert member_market_ids(event) == ("a", "b")


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"markets": None},
        {"markets": {"id": "a"}},
        {"markets": "a"},
        {"markets": []},
        [],
        "event",
        None,
    ],
)
def test_member_market_ids_is_empty_when_markets_is_not_a_list(payload: Any) -> None:
    assert member_market_ids(payload) == ()


# ------------------------------------------------------------------ one_yes


def event_with(enable_neg_risk: bool | None) -> VenueEventIdentity:
    return VenueEventIdentity(venue=VENUE, venue_id="e1", enable_neg_risk=enable_neg_risk)


@pytest.mark.parametrize(
    ("event_flag", "market_flag", "expected"),
    [
        (True, False, True),
        (True, None, True),
        (True, True, True),
        (False, True, True),
        (None, True, True),
        (False, False, False),
        (False, None, False),
        (None, False, False),
        (None, None, False),
        (None, "true", False),
        (None, 1, False),
    ],
)
def test_one_yes_is_the_event_flag_or_the_market_flag(
    event_flag: bool | None, market_flag: Any, expected: bool
) -> None:
    market: dict[str, Any] = {} if market_flag is None else {"negRisk": market_flag}

    assert one_yes(event=event_with(event_flag), market=market) is expected
