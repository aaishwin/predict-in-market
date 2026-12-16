"""Kalshi venue identity: series, event and market records from Kalshi REST payloads."""

from collections.abc import Mapping
from typing import Any

from pme.contracts.identity import (
    IdentityOutcome,
    IdentityReason,
    MarketIdentity,
    UnresolvedIdentity,
    VenueEventIdentity,
    VenueSeriesIdentity,
    market_id_for,
)
from pme.contracts.parsing import optional_text, shown
from pme.contracts.quantity import Refusal
from pme.identity.groups import GroupRule
from pme.venues.kalshi.parse_market import kalshi_status

VENUE = "kalshi"


def market_key(payload: Mapping[str, Any]) -> str | None:
    value = payload.get("ticker")
    return value if isinstance(value, str) and value else None


def resolve_event(payload: object) -> VenueEventIdentity | None:
    if not isinstance(payload, Mapping):
        return None
    event_ticker = optional_text(payload, "event_ticker")
    if not event_ticker:
        return None
    return VenueEventIdentity(
        venue=VENUE,
        venue_id=event_ticker,
        series_id=optional_text(payload, "series_ticker") or None,
        title=optional_text(payload, "title") or "",
        category=optional_text(payload, "category"),
        enable_neg_risk=None,
        neg_risk_augmented=None,
        mutually_exclusive=_json_bool(payload, "mutually_exclusive"),
        collateral_return_type=optional_text(payload, "collateral_return_type") or None,
    )


def resolve_series(payload: object) -> VenueSeriesIdentity | None:
    if not isinstance(payload, Mapping):
        return None
    ticker = optional_text(payload, "ticker")
    if not ticker:
        return None
    return VenueSeriesIdentity(
        venue=VENUE,
        venue_id=ticker,
        title=optional_text(payload, "title") or "",
        category=optional_text(payload, "category"),
        frequency=optional_text(payload, "frequency"),
        market_type=None,
    )


def one_yes(*, event: VenueEventIdentity) -> bool:
    return event.collateral_return_type == "MECNET" or event.mutually_exclusive is True


def resolve_market(
    payload: Mapping[str, Any],
    *,
    venue_event_id: str | None,
    venue_series_id: str | None,
    group: GroupRule,
) -> MarketIdentity | UnresolvedIdentity | None:
    ticker = market_key(payload)
    if ticker is None:
        return None

    # Combos carry market_type "binary", so the collection ticker decides before the type.
    collection = payload.get("mve_collection_ticker")
    if collection:
        return _unresolved(
            ticker,
            IdentityReason.COMBO_MARKET,
            f"{ticker}: mve_collection_ticker {shown(collection)} marks a combo market",
        )

    market_type = payload.get("market_type")
    if market_type != "binary":
        return _unresolved(
            ticker,
            IdentityReason.SCALAR_MARKET,
            f"{ticker}: market_type {shown(market_type)} is not binary",
        )

    raw_status = optional_text(payload, "status")
    if not raw_status:
        return None
    lifecycle = kalshi_status(raw_status)
    if isinstance(lifecycle, Refusal):
        return None

    return MarketIdentity(
        venue=VENUE,
        venue_market_id=ticker,
        market_id=market_id_for(VENUE, ticker),
        venue_event_id=venue_event_id,
        venue_series_id=venue_series_id,
        market_type="binary",
        group_role=group.group_role,
        group_cardinality=group.group_cardinality,
        group_semantics=group.group_semantics,
        status=lifecycle,
        question_id=None,
        neg_risk_market_id=None,
        neg_risk_request_id=None,
        outcomes=(
            IdentityOutcome(index=0, label="YES"),
            IdentityOutcome(index=1, label="NO"),
        ),
    )


def _json_bool(payload: Mapping[str, Any], field: str) -> bool | None:
    value = payload.get(field)
    return value if isinstance(value, bool) else None


def _unresolved(key: str, reason: IdentityReason, detail: str) -> UnresolvedIdentity:
    return UnresolvedIdentity(venue=VENUE, venue_market_id=key, reason=reason, detail=detail)
