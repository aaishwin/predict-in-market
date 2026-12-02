"""Closed sets are closed: exact members, exact order, exact metric-label shape.

Every enum here is a vocabulary the rest of the engine branches on, so a silently
added or renamed member changes behaviour without changing a call site.
"""

import re
from enum import StrEnum
from typing import get_args

import pytest

from pme.contracts.enums import (
    BookSource,
    BookStatus,
    Comparator,
    Decision,
    GroupRole,
    GroupSemantics,
    MarketStatus,
    OpportunityState,
    QtyBasis,
    Realization,
    ReasonCode,
    RungStatus,
    Tier,
    Unit,
)
from pme.platform.settings import QtyBasis as SettingsQtyBasis

# Written out, not derived from the enum: deriving the expected value from the
# thing under test proves nothing.
REASON_CODE_VALUES = (
    "NO_BOOK",
    "MISSING_SIDE",
    "SEQ_GAP",
    "HASH_MISMATCH",
    "RESYNCING",
    "STALE_BOOK",
    "STALE_SKEW",
    "CROSSED_BOOK",
    "TICK_UNKNOWN",
    "FEE_UNKNOWN",
    "UNKNOWN_FEE_SCHEME",
    "UNKNOWN_CONVERSION_FEE",
    "CLIP_EXCEEDS_DEPTH",
    "MARKET_CLOSED",
    "SCALAR_OR_COMBO",
    "MATCH_TIER_NOT_AUTO",
    "RULE_AMENDED",
    "CLOCK_REGRESSION",
    "VENUE_MAINTENANCE",
    "POST_PROPOSAL_CHALLENGE",
    "PRICE_BELOW_TICK",
    "TICK_OFF_GRID",
    "SETTLEMENT_DIVERGENCE",
    "LEG_SEQUENCE_RISK",
    "HAIRCUT_UNSET",
    "AGE_UNVERIFIABLE",
    "RULE_AMENDMENT",
    "ENGINE_RESTART",
    "DEADLINE_INFERRED",
)


def test_reason_code_has_exactly_the_29_names_in_order() -> None:
    assert tuple(code.value for code in ReasonCode) == REASON_CODE_VALUES


def test_rule_amended_and_rule_amendment_are_two_distinct_members() -> None:
    """Two near-identical names are two members, each with its own value.

    Read through `__members__` rather than as `ReasonCode.A is not ReasonCode.B`: the
    two member literals are disjoint by construction, so a type checker reports the
    direct comparison as a check that cannot fail.
    """
    members = ReasonCode.__members__

    assert members["RULE_AMENDED"].value == "RULE_AMENDED"
    assert members["RULE_AMENDMENT"].value == "RULE_AMENDMENT"
    assert members["RULE_AMENDED"] is not members["RULE_AMENDMENT"]


def test_every_reason_code_is_a_valid_metric_label() -> None:
    pattern = re.compile(r"^[A-Z][A-Z_]+$")
    offenders = [code.value for code in ReasonCode if pattern.match(code.value) is None]
    assert offenders == []


def test_settings_qty_basis_literal_matches_contract_enum_in_order() -> None:
    assert get_args(SettingsQtyBasis) == tuple(basis.value for basis in QtyBasis)


def test_settings_qty_basis_literal_matches_contract_enum_as_a_set() -> None:
    assert set(get_args(SettingsQtyBasis)) == {basis.value for basis in QtyBasis}


def test_book_status_has_exactly_the_five_states() -> None:
    assert tuple(status.value for status in BookStatus) == (
        "LIVE",
        "RESYNCING",
        "INCOMPLETE",
        "STALE",
        "CLOSED",
    )
    assert len(BookStatus) == 5


@pytest.mark.parametrize(
    ("closed_set", "expected"),
    [
        (RungStatus, {"COMPUTED", "NOT_COMPUTED"}),
        (Comparator, {"EQ", "GE", "GT", "LE", "LT"}),
        (GroupRole, {"MEMBER", "WHOLE"}),
        (GroupSemantics, {"one_yes", "independent"}),
        (Realization, {"SETTLEMENT", "CONVERSION"}),
        (BookSource, {"KEYFRAME", "DELTA"}),
        (Unit, {"micros", "price_micros", "bps", "ms", "s"}),
        (MarketStatus, {"ACTIVE", "CLOSED", "RESOLVED", "ARCHIVED"}),
        (OpportunityState, {"DETECTED", "QUALIFIED", "EXPIRED", "CLOSED"}),
        (Tier, {"AUTO", "REVIEW", "REJECT"}),
        (Decision, {"APPROVED", "REJECTED", "STALE"}),
    ],
    ids=[
        "rung_status",
        "comparator",
        "group_role",
        "group_semantics",
        "realization",
        "book_source",
        "unit",
        "market_status",
        "opportunity_state",
        "tier",
        "decision",
    ],
)
def test_closed_set_members_are_exactly_the_declared_ones(
    closed_set: type[StrEnum], expected: set[str]
) -> None:
    assert {member.value for member in closed_set} == expected
