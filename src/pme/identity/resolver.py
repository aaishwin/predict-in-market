"""Join one venue's discovery frames into canonical identity records.

Pure: no database, network or file reads. A frame that does not decode, and a market whose
lifecycle is unreadable, log a warning and contribute nothing to the batch.
"""

import json
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from pme.contracts.identity import (
    IdentityBatch,
    IdentityReason,
    MarketIdentity,
    UnresolvedIdentity,
    VenueEventIdentity,
    VenueSeriesIdentity,
)
from pme.contracts.parsing import optional_text, shown
from pme.identity import kalshi, polymarket
from pme.identity.groups import GroupRule, derive_group

_log = logging.getLogger(__name__)

_MARKETS_ROUTE = "/markets"
_EVENTS_ROUTE = "/events"
_SERIES_ROUTE = "/series"


class Frame(Protocol):
    """The two frame fields the resolver reads.

    `RawFrame` lives in `pme.bronze`, a sibling layer that `.importlinter` forbids identity
    from importing, so the input is named structurally instead.
    """

    @property
    def market_id(self) -> str: ...

    @property
    def payload(self) -> bytes: ...


@dataclass(frozen=True)
class _Joined:
    """The event a market belongs to and the inputs its group rule needs."""

    event: VenueEventIdentity
    member_count: int
    one_yes: bool
    venue_series_id: str | None


def resolve(venue: str, frames: Sequence[Frame]) -> IdentityBatch:
    if venue not in (kalshi.VENUE, polymarket.VENUE):
        raise ValueError(f"identity resolves kalshi and polymarket only, got {venue!r}")
    market_frames, event_frames, series_frames = _split_frames(frames)
    # A partial or degraded walk resolves nothing.
    if not market_frames or not event_frames:
        return IdentityBatch(venue=venue)

    market_items = _collapse_markets(venue, market_frames)
    events, event_items = _collapse_events(venue, event_frames)
    series = _collapse_series(series_frames) if venue == kalshi.VENUE else {}

    owners: dict[str, tuple[str, ...]] = {}
    member_counts: dict[str, int] = {}
    if venue == polymarket.VENUE:
        owners = _polymarket_owners(event_items)
    else:
        member_counts = _kalshi_member_counts(market_items)

    markets: list[MarketIdentity] = []
    unresolved: list[UnresolvedIdentity] = []
    token_owners: dict[str, str] = {}
    for key, payload in market_items.items():
        joined = _join(
            venue,
            key,
            payload,
            events=events,
            event_items=event_items,
            owners=owners,
            member_counts=member_counts,
        )
        if isinstance(joined, UnresolvedIdentity):
            unresolved.append(joined)
            continue
        group = derive_group(member_count=joined.member_count, one_yes=joined.one_yes)
        resolved = _resolve_market(venue, payload, joined=joined, group=group)
        if resolved is None:
            _log.warning(
                "identity.market_skipped",
                extra={"venue": venue, "venue_market_id": key},
            )
            continue
        if isinstance(resolved, UnresolvedIdentity):
            unresolved.append(resolved)
            continue
        conflict = _token_conflict(resolved, token_owners)
        if conflict is not None:
            unresolved.append(conflict)
            continue
        for outcome in resolved.outcomes:
            if outcome.token_id is not None:
                token_owners[outcome.token_id] = resolved.venue_market_id
        markets.append(resolved)

    return IdentityBatch(
        venue=venue,
        series=tuple(series.values()),
        events=tuple(events.values()),
        markets=tuple(markets),
        unresolved=tuple(unresolved),
    )


def _split_frames(frames: Sequence[Frame]) -> tuple[list[Frame], list[Frame], list[Frame]]:
    markets: list[Frame] = []
    events: list[Frame] = []
    series: list[Frame] = []
    for frame in frames:
        _, _, route = frame.market_id.partition(":")
        if route == _MARKETS_ROUTE:
            markets.append(frame)
        elif route == _EVENTS_ROUTE:
            events.append(frame)
        elif route == _SERIES_ROUTE:
            series.append(frame)
    return markets, events, series


def _decode_items(frame: Frame, key: str) -> list[object]:
    try:
        decoded: object = json.loads(frame.payload)
    except (json.JSONDecodeError, UnicodeDecodeError):
        _log.warning(
            "identity.frame_unreadable",
            extra={"market_id": frame.market_id, "key": key, "reason": "not JSON"},
        )
        return []
    if not isinstance(decoded, Mapping):
        _log.warning(
            "identity.frame_unreadable",
            extra={
                "market_id": frame.market_id,
                "key": key,
                "reason": f"body is a {type(decoded).__name__}, not an object",
            },
        )
        return []
    items = decoded.get(key)
    if not isinstance(items, list):
        _log.warning(
            "identity.frame_unreadable",
            extra={
                "market_id": frame.market_id,
                "key": key,
                "reason": f"{key} is a {type(items).__name__}, not a list",
            },
        )
        return []
    return items


def _collapse_markets(venue: str, frames: Sequence[Frame]) -> dict[str, Mapping[str, Any]]:
    items: dict[str, Mapping[str, Any]] = {}
    for frame in frames:
        for entry in _decode_items(frame, "markets"):
            if not isinstance(entry, Mapping):
                continue
            key = _market_key(venue, entry)
            if key is None:
                continue
            items[key] = entry
    return items


def _collapse_events(
    venue: str, frames: Sequence[Frame]
) -> tuple[dict[str, VenueEventIdentity], dict[str, Mapping[str, Any]]]:
    identities: dict[str, VenueEventIdentity] = {}
    payloads: dict[str, Mapping[str, Any]] = {}
    for frame in frames:
        for entry in _decode_items(frame, "events"):
            if not isinstance(entry, Mapping):
                continue
            identity = _event_identity(venue, entry)
            if identity is None:
                continue
            identities[identity.venue_id] = identity
            payloads[identity.venue_id] = entry
    return identities, payloads


def _collapse_series(frames: Sequence[Frame]) -> dict[str, VenueSeriesIdentity]:
    series: dict[str, VenueSeriesIdentity] = {}
    for frame in frames:
        for entry in _decode_items(frame, "series"):
            identity = kalshi.resolve_series(entry)
            if identity is not None:
                series[identity.venue_id] = identity
    return series


def _market_key(venue: str, payload: Mapping[str, Any]) -> str | None:
    if venue == polymarket.VENUE:
        return polymarket.market_key(payload)
    return kalshi.market_key(payload)


def _event_identity(venue: str, payload: Mapping[str, Any]) -> VenueEventIdentity | None:
    if venue == polymarket.VENUE:
        return polymarket.resolve_event(payload)
    return kalshi.resolve_event(payload)


def _polymarket_owners(
    event_items: Mapping[str, Mapping[str, Any]],
) -> dict[str, tuple[str, ...]]:
    owners: dict[str, tuple[str, ...]] = {}
    for event_id, payload in event_items.items():
        for market_id in polymarket.member_market_ids(payload):
            listed = owners.get(market_id, ())
            if event_id not in listed:
                owners[market_id] = (*listed, event_id)
    return owners


def _kalshi_member_counts(market_items: Mapping[str, Mapping[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for payload in market_items.values():
        event_ticker = optional_text(payload, "event_ticker")
        if event_ticker:
            counts[event_ticker] = counts.get(event_ticker, 0) + 1
    return counts


def _join(
    venue: str,
    key: str,
    payload: Mapping[str, Any],
    *,
    events: Mapping[str, VenueEventIdentity],
    event_items: Mapping[str, Mapping[str, Any]],
    owners: Mapping[str, tuple[str, ...]],
    member_counts: Mapping[str, int],
) -> _Joined | UnresolvedIdentity:
    if venue == polymarket.VENUE:
        return _join_polymarket(key, payload, events=events, event_items=event_items, owners=owners)
    return _join_kalshi(key, payload, events=events, member_counts=member_counts)


def _join_polymarket(
    key: str,
    payload: Mapping[str, Any],
    *,
    events: Mapping[str, VenueEventIdentity],
    event_items: Mapping[str, Mapping[str, Any]],
    owners: Mapping[str, tuple[str, ...]],
) -> _Joined | UnresolvedIdentity:
    listed_by: tuple[str, ...] = owners.get(key, ())
    if not listed_by:
        return _unresolved(
            polymarket.VENUE,
            key,
            IdentityReason.EVENT_UNKNOWN,
            f"{key}: no event in this walk lists it under markets",
        )
    if len(listed_by) > 1:
        return _unresolved(
            polymarket.VENUE,
            key,
            IdentityReason.MULTI_EVENT_MEMBER,
            f"{key}: listed by events {', '.join(listed_by)}; one event must own it",
        )
    event_id = next(iter(listed_by))
    return _Joined(
        event=events[event_id],
        member_count=len(polymarket.member_market_ids(event_items[event_id])),
        one_yes=polymarket.one_yes(event=events[event_id], market=payload),
        venue_series_id=None,
    )


def _join_kalshi(
    key: str,
    payload: Mapping[str, Any],
    *,
    events: Mapping[str, VenueEventIdentity],
    member_counts: Mapping[str, int],
) -> _Joined | UnresolvedIdentity:
    event_ticker = optional_text(payload, "event_ticker")
    if not event_ticker or event_ticker not in events:
        return _unresolved(
            kalshi.VENUE,
            key,
            IdentityReason.EVENT_UNKNOWN,
            f"{key}: event_ticker {shown(event_ticker)} has no event in this walk",
        )
    event = events[event_ticker]
    return _Joined(
        event=event,
        member_count=member_counts.get(event_ticker, 1),
        one_yes=kalshi.one_yes(event=event),
        venue_series_id=event.series_id,
    )


def _resolve_market(
    venue: str,
    payload: Mapping[str, Any],
    *,
    joined: _Joined,
    group: GroupRule,
) -> MarketIdentity | UnresolvedIdentity | None:
    if venue == polymarket.VENUE:
        return polymarket.resolve_market(payload, venue_event_id=joined.event.venue_id, group=group)
    return kalshi.resolve_market(
        payload,
        venue_event_id=joined.event.venue_id,
        venue_series_id=joined.venue_series_id,
        group=group,
    )


def _token_conflict(market: MarketIdentity, owners: Mapping[str, str]) -> UnresolvedIdentity | None:
    seen: set[str] = set()
    for outcome in market.outcomes:
        token_id = outcome.token_id
        if token_id is None:
            continue
        if token_id in seen:
            return _unresolved(
                market.venue,
                market.venue_market_id,
                IdentityReason.TOKEN_ID_CONFLICT,
                f"{market.venue_market_id}: token id {token_id} appears twice in its outcomes",
            )
        if token_id in owners:
            return _unresolved(
                market.venue,
                market.venue_market_id,
                IdentityReason.TOKEN_ID_CONFLICT,
                f"{market.venue_market_id}: token id {token_id} is already claimed by "
                f"{owners[token_id]}",
            )
        seen.add(token_id)
    return None


def _unresolved(venue: str, key: str, reason: IdentityReason, detail: str) -> UnresolvedIdentity:
    return UnresolvedIdentity(venue=venue, venue_market_id=key, reason=reason, detail=detail)
