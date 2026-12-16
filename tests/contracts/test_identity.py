import pytest
from pydantic import ValidationError

from pme.contracts.enums import GroupRole, GroupSemantics, MarketStatus
from pme.contracts.identity import (
    IdentityBatch,
    IdentityOutcome,
    IdentityReason,
    MarketIdentity,
    UnresolvedIdentity,
    VenueEventIdentity,
    VenueSeriesIdentity,
    market_id_for,
)

REASON_MEMBERS = (
    "SCALAR_MARKET",
    "COMBO_MARKET",
    "OUTCOMES_NOT_BINARY",
    "TOKEN_IDS_MISSING",
    "TOKEN_IDS_INVALID",
    "EVENT_UNKNOWN",
    "MULTI_EVENT_MEMBER",
    "TOKEN_ID_CONFLICT",
)


def whole_market(**overrides: object) -> MarketIdentity:
    fields: dict[str, object] = {
        "venue": "kalshi",
        "venue_market_id": "KX-1",
        "market_id": "kalshi:KX-1",
        "market_type": "binary",
        "group_role": GroupRole.WHOLE,
        "group_cardinality": 1,
        "group_semantics": GroupSemantics.ONE_YES,
        "status": MarketStatus.ACTIVE,
        "outcomes": (IdentityOutcome(index=0, label="YES"), IdentityOutcome(index=1, label="NO")),
    }
    fields.update(overrides)
    return MarketIdentity(**fields)  # type: ignore[arg-type]


def test_identity_reason_members_are_exactly_the_pinned_set() -> None:
    assert [member.name for member in IdentityReason] == list(REASON_MEMBERS)
    assert [member.value for member in IdentityReason] == list(REASON_MEMBERS)
    assert all(isinstance(member, str) for member in IdentityReason)


def test_market_id_for_joins_venue_and_venue_market_id() -> None:
    assert market_id_for("kalshi", "KX-1") == "kalshi:KX-1"


@pytest.mark.parametrize(("venue", "venue_market_id"), [("", "KX-1"), ("kalshi", "")])
def test_market_id_for_rejects_empty_parts(venue: str, venue_market_id: str) -> None:
    with pytest.raises(ValueError):
        market_id_for(venue, venue_market_id)


def test_whole_market_takes_cardinality_one() -> None:
    market = whole_market()

    assert market.group_cardinality == 1
    assert market.market_id == "kalshi:KX-1"


@pytest.mark.parametrize("cardinality", [2, 3, 12])
def test_member_market_takes_two_or_more(cardinality: int) -> None:
    market = whole_market(
        group_role=GroupRole.MEMBER,
        group_cardinality=cardinality,
        group_semantics=GroupSemantics.INDEPENDENT,
    )

    assert market.group_cardinality == cardinality


def test_whole_market_with_cardinality_two_is_rejected() -> None:
    with pytest.raises(ValidationError):
        whole_market(group_cardinality=2)


def test_member_market_with_cardinality_one_is_rejected() -> None:
    with pytest.raises(ValidationError):
        whole_market(group_role=GroupRole.MEMBER, group_cardinality=1)


def test_group_cardinality_zero_is_rejected() -> None:
    with pytest.raises(ValidationError):
        whole_market(group_cardinality=0)


def test_market_identity_is_frozen() -> None:
    market = whole_market()

    with pytest.raises(ValidationError):
        market.venue = "polymarket"


def test_empty_detail_unresolved_identity_is_rejected() -> None:
    with pytest.raises(ValidationError):
        UnresolvedIdentity(
            venue="kalshi",
            venue_market_id="KX-1",
            reason=IdentityReason.EVENT_UNKNOWN,
            detail="",
        )


def test_identity_batch_defaults_to_empty_tuples() -> None:
    batch = IdentityBatch(venue="kalshi")

    assert batch.series == ()
    assert batch.events == ()
    assert batch.markets == ()
    assert batch.unresolved == ()


def test_identity_batch_carries_every_record_kind() -> None:
    batch = IdentityBatch(
        venue="kalshi",
        series=(VenueSeriesIdentity(venue="kalshi", venue_id="KXCPIYOY"),),
        events=(VenueEventIdentity(venue="kalshi", venue_id="KXCPIYOY-26DEC"),),
        markets=(whole_market(),),
        unresolved=(
            UnresolvedIdentity(
                venue="kalshi",
                venue_market_id="KX-2",
                reason=IdentityReason.SCALAR_MARKET,
                detail="scalar market with no binary outcome set",
            ),
        ),
    )

    assert batch.series[0].venue_id == "KXCPIYOY"
    assert batch.events[0].venue_id == "KXCPIYOY-26DEC"
    assert batch.markets[0].outcomes[0].label == "YES"
    assert batch.unresolved[0].reason is IdentityReason.SCALAR_MARKET
