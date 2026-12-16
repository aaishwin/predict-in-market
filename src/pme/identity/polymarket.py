"""Polymarket venue identity: event, membership and market records from Gamma payloads."""

from collections.abc import Mapping
from typing import Any

from pme.contracts.identity import (
    IdentityOutcome,
    IdentityReason,
    MarketIdentity,
    UnresolvedIdentity,
    VenueEventIdentity,
    market_id_for,
)
from pme.contracts.parsing import optional_text, shown
from pme.contracts.quantity import Refusal
from pme.identity.groups import GroupRule
from pme.venues.polymarket.parse_market import (
    decoded_list,
    market_status,
    token_pair,
    token_version,
)

VENUE = "polymarket"


def market_key(payload: Mapping[str, Any]) -> str | None:
    value = payload.get("id")
    return value if isinstance(value, str) and value else None


def resolve_event(payload: object) -> VenueEventIdentity | None:
    if not isinstance(payload, Mapping):
        return None
    event_id = optional_text(payload, "id")
    if not event_id:
        return None
    return VenueEventIdentity(
        venue=VENUE,
        venue_id=event_id,
        title=optional_text(payload, "title") or "",
        category=optional_text(payload, "category"),
        enable_neg_risk=_json_bool(payload, "enableNegRisk"),
        neg_risk_augmented=_json_bool(payload, "negRiskAugmented"),
        series_id=None,
        mutually_exclusive=None,
        collateral_return_type=None,
    )


def member_market_ids(payload: object) -> tuple[str, ...]:
    if not isinstance(payload, Mapping):
        return ()
    markets = payload.get("markets")
    if not isinstance(markets, list):
        return ()
    ids: list[str] = []
    for entry in markets:
        if not isinstance(entry, Mapping):
            continue
        market_id = optional_text(entry, "id")
        if market_id:
            ids.append(market_id)
    # A repeated listing would inflate the event's member count and split a one-market event.
    return tuple(dict.fromkeys(ids))


def one_yes(*, event: VenueEventIdentity, market: Mapping[str, Any]) -> bool:
    return event.enable_neg_risk is True or market.get("negRisk") is True


def resolve_market(
    payload: Mapping[str, Any],
    *,
    venue_event_id: str,
    group: GroupRule,
) -> MarketIdentity | UnresolvedIdentity | None:
    key = market_key(payload)
    if key is None:
        return None

    labels = _binary_labels(key, payload)
    if isinstance(labels, UnresolvedIdentity):
        return labels

    raw_type = optional_text(payload, "marketType")
    if raw_type not in (None, "", "binary", "normal"):
        return _unresolved(
            key,
            IdentityReason.SCALAR_MARKET,
            f"{key}: marketType {shown(raw_type)} is not binary",
        )

    version = token_version(payload)
    if isinstance(version, Refusal):
        return _unresolved(key, IdentityReason.TOKEN_IDS_INVALID, f"{key}: {version.detail}")
    tokens = token_pair(payload, version=version)
    if tokens is None:
        return _unresolved(
            key,
            IdentityReason.TOKEN_IDS_MISSING,
            f"{key}: {version} token ids are absent or null",
        )
    if isinstance(tokens, Refusal):
        return _unresolved(key, IdentityReason.TOKEN_IDS_INVALID, f"{key}: {tokens.detail}")

    lifecycle = market_status(payload)
    if isinstance(lifecycle, Refusal):
        return None

    condition_id = optional_text(payload, "conditionId")
    return MarketIdentity(
        venue=VENUE,
        venue_market_id=key,
        market_id=market_id_for(VENUE, key),
        venue_event_id=venue_event_id,
        venue_series_id=None,
        market_type="binary",
        group_role=group.group_role,
        group_cardinality=group.group_cardinality,
        group_semantics=group.group_semantics,
        status=lifecycle,
        question_id=optional_text(payload, "questionID"),
        neg_risk_market_id=optional_text(payload, "negRiskMarketID"),
        neg_risk_request_id=optional_text(payload, "negRiskRequestID"),
        outcomes=(
            IdentityOutcome(
                index=0, label=labels[0], token_id=tokens[0], condition_id=condition_id
            ),
            IdentityOutcome(
                index=1, label=labels[1], token_id=tokens[1], condition_id=condition_id
            ),
        ),
    )


def _binary_labels(key: str, payload: Mapping[str, Any]) -> tuple[str, str] | UnresolvedIdentity:
    raw = decoded_list(payload, "outcomes")
    if isinstance(raw, Refusal):
        return _unresolved(
            key,
            IdentityReason.OUTCOMES_NOT_BINARY,
            f"{key}: outcomes is unreadable: {raw.detail}",
        )
    if len(raw) != 2:
        return _unresolved(
            key,
            IdentityReason.OUTCOMES_NOT_BINARY,
            f"{key}: outcomes lists {len(raw)} labels, and a binary market has 2",
        )
    first, second = raw
    if not isinstance(first, str) or not first or not isinstance(second, str) or not second:
        return _unresolved(
            key,
            IdentityReason.OUTCOMES_NOT_BINARY,
            f"{key}: outcomes {shown(raw)} is not two non-empty labels",
        )
    return first, second


def _json_bool(payload: Mapping[str, Any], field: str) -> bool | None:
    value = payload.get(field)
    return value if isinstance(value, bool) else None


def _unresolved(key: str, reason: IdentityReason, detail: str) -> UnresolvedIdentity:
    return UnresolvedIdentity(venue=VENUE, venue_market_id=key, reason=reason, detail=detail)
