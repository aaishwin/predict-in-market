"""Identity records shared by the resolver, the ingest tee and the store writer.

`.importlinter` puts `pme.identity` above `pme.store`, so the store writer cannot import the
resolver's records. They live here, in the bottom layer both sides may import.
"""

from enum import StrEnum
from typing import Self

from pydantic import Field, model_validator

from .enums import GroupRole, GroupSemantics, MarketStatus
from .quantity import FrozenModel, StrictInt

__all__ = [
    "IdentityBatch",
    "IdentityOutcome",
    "IdentityReason",
    "MarketIdentity",
    "UnresolvedIdentity",
    "VenueEventIdentity",
    "VenueSeriesIdentity",
    "market_id_for",
]


class IdentityReason(StrEnum):
    SCALAR_MARKET = "SCALAR_MARKET"
    COMBO_MARKET = "COMBO_MARKET"
    OUTCOMES_NOT_BINARY = "OUTCOMES_NOT_BINARY"
    TOKEN_IDS_MISSING = "TOKEN_IDS_MISSING"
    TOKEN_IDS_INVALID = "TOKEN_IDS_INVALID"
    EVENT_UNKNOWN = "EVENT_UNKNOWN"
    MULTI_EVENT_MEMBER = "MULTI_EVENT_MEMBER"
    TOKEN_ID_CONFLICT = "TOKEN_ID_CONFLICT"


def market_id_for(venue: str, venue_market_id: str) -> str:
    if not venue or not venue_market_id:
        raise ValueError("market_id_for needs a non-empty venue and venue_market_id")
    return f"{venue}:{venue_market_id}"


class IdentityOutcome(FrozenModel):
    index: StrictInt = Field(ge=0)
    label: str = Field(min_length=1)
    token_id: str | None = None
    condition_id: str | None = None


class VenueSeriesIdentity(FrozenModel):
    venue: str = Field(min_length=1)
    venue_id: str = Field(min_length=1)
    title: str = ""
    category: str | None = None
    frequency: str | None = None
    market_type: str | None = None


class VenueEventIdentity(FrozenModel):
    venue: str = Field(min_length=1)
    venue_id: str = Field(min_length=1)
    series_id: str | None = None
    title: str = ""
    category: str | None = None
    enable_neg_risk: bool | None = None
    neg_risk_augmented: bool | None = None
    mutually_exclusive: bool | None = None
    collateral_return_type: str | None = None


class MarketIdentity(FrozenModel):
    venue: str = Field(min_length=1)
    venue_market_id: str = Field(min_length=1)
    market_id: str = Field(min_length=1)
    venue_event_id: str | None = None
    venue_series_id: str | None = None
    market_type: str = Field(min_length=1)
    group_role: GroupRole
    group_cardinality: StrictInt = Field(ge=1)
    group_semantics: GroupSemantics
    status: MarketStatus
    question_id: str | None = None
    neg_risk_market_id: str | None = None
    neg_risk_request_id: str | None = None
    outcomes: tuple[IdentityOutcome, ...] = ()

    @model_validator(mode="after")
    def group_role_matches_cardinality(self) -> Self:
        if self.group_role is GroupRole.WHOLE and self.group_cardinality != 1:
            raise ValueError(
                f"WHOLE market {self.market_id} has group_cardinality "
                f"{self.group_cardinality}; a whole market has cardinality 1"
            )
        if self.group_role is GroupRole.MEMBER and self.group_cardinality < 2:
            raise ValueError(
                f"MEMBER market {self.market_id} has group_cardinality "
                f"{self.group_cardinality}; a member needs at least 2"
            )
        return self


class UnresolvedIdentity(FrozenModel):
    venue: str = Field(min_length=1)
    venue_market_id: str = Field(min_length=1)
    reason: IdentityReason
    detail: str = Field(min_length=1)


class IdentityBatch(FrozenModel):
    venue: str = Field(min_length=1)
    series: tuple[VenueSeriesIdentity, ...] = ()
    events: tuple[VenueEventIdentity, ...] = ()
    markets: tuple[MarketIdentity, ...] = ()
    unresolved: tuple[UnresolvedIdentity, ...] = ()
