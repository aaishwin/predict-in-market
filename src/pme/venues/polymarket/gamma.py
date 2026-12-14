from __future__ import annotations

import re
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from typing import Any

from pme.contracts import MarketVersion, ReasonCode, Refusal
from pme.platform.clock import Clock
from pme.platform.pagination import (
    CursorStalled,
    Done,
    NextQuery,
    Page,
    PaginationState,
    advance,
    canonical_query,
)
from pme.venues.polymarket.client import (
    PolymarketClient,
    VenueResponse,
    classify_status,
    decode_body,
    decode_envelope,
    recv_ms,
)
from pme.venues.polymarket.limits import (
    GAMMA_EVENT,
    GAMMA_EVENTS,
    GAMMA_EVENTS_KEYSET,
    GAMMA_MARKET,
    GAMMA_MARKETS,
    GAMMA_MARKETS_KEYSET,
    Endpoint,
)
from pme.venues.polymarket.parse import (
    EventMarket,
    PolymarketEvent,
    next_cursor,
    parse_event,
    parse_event_market,
    parse_market,
)

__all__ = [
    "KEYSET_LIMIT",
    "MAX_OFFSET",
    "EventPage",
    "MarketPage",
    "PageRefused",
    "get_event",
    "get_market",
    "list_events_keyset",
    "list_markets",
    "list_markets_keyset",
]

KEYSET_LIMIT = 100
"""The page size every keyset page asks for: the venue clamps `limit` at 100 silently, so a
larger number would be a value the venue rewrites. `offset` is never sent."""

MAX_OFFSET = 2000
"""The last `offset` `GET /markets` honours; above it the venue answers 422 (P7 amendment)."""

_ID = re.compile(r"[0-9]{1,32}")
"""A Gamma market or event id: decimal digits, which is the shape of every id in the captures.

Enforced before the id is interpolated into a path. `client.check_path` refuses a segment
that would change the route as well; this pattern refuses the same values one step earlier, so
a hostile id never reaches the transport at all.
"""


@dataclass(frozen=True)
class PageRefused:
    status: int
    reason: str


@dataclass(frozen=True)
class MarketPage:
    items: tuple[MarketVersion | Refusal, ...]
    response: VenueResponse
    cursor: str | None = None
    terminal: Done | CursorStalled | PageRefused | None = None


@dataclass(frozen=True)
class EventPage:
    events: tuple[PolymarketEvent | Refusal, ...]
    markets: tuple[EventMarket | Refusal, ...]
    response: VenueResponse
    cursor: str | None = None
    terminal: Done | CursorStalled | PageRefused | None = None


def _market_key(value: str, *, what: str) -> str:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise ValueError(f"{what} {value!r} is not a run of decimal digits, which is a Gamma id")
    return value


def _array_items(value: object, *, where: str) -> tuple[Mapping[str, Any] | Refusal, ...] | Refusal:
    if not isinstance(value, list):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{where} is a {type(value).__name__}, not an array",
        )
    items: list[Mapping[str, Any] | Refusal] = []
    for index, item in enumerate(value):
        if isinstance(item, Mapping):
            items.append(item)
            continue
        items.append(
            Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"{where}[{index}] is a {type(item).__name__}, not an object",
            )
        )
    return tuple(items)


def _ids(objects: tuple[Mapping[str, Any] | Refusal, ...]) -> tuple[str, ...]:
    ids: list[str] = []
    for item in objects:
        if isinstance(item, Refusal):
            continue
        value = item.get("id")
        if isinstance(value, str) and value:
            ids.append(value)
    return tuple(ids)


def _market(item: Mapping[str, Any] | Refusal, *, ts_recv_ms: int) -> MarketVersion | Refusal:
    if isinstance(item, Refusal):
        return item
    return parse_market(item, ts_recv_ms=ts_recv_ms)


def _event(item: Mapping[str, Any] | Refusal, *, ts_recv_ms: int) -> PolymarketEvent | Refusal:
    if isinstance(item, Refusal):
        return item
    return parse_event(item, ts_recv_ms=ts_recv_ms)


def _refusal_reason(response: VenueResponse) -> str:
    verdict = classify_status(response.status, decode_envelope(response.raw))
    return verdict.reason


def _page_refused(response: VenueResponse, *, reason: str | None = None) -> PageRefused:
    return PageRefused(
        status=response.status,
        reason=_refusal_reason(response) if reason is None else reason,
    )


def _cursor(value: str | None) -> str | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise ValueError(f"a cursor is a non-empty string, got {type(value).__name__}")
    return value


@dataclass(frozen=True)
class _KeysetPage:
    items: tuple[Mapping[str, Any] | Refusal, ...]
    response: VenueResponse
    cursor: str | None
    terminal: Done | CursorStalled | PageRefused | None = None


async def _walk(
    client: PolymarketClient,
    endpoint: Endpoint,
    *,
    field: str,
    limit: int,
    cursor: str | None,
) -> AsyncIterator[_KeysetPage]:
    params = (("limit", str(endpoint.clamp_limit(limit))),)
    state = PaginationState(endpoint=endpoint.name, canonical_query=canonical_query(dict(params)))
    current = _cursor(cursor)
    while True:
        query = params if current is None else (*params, ("cursor", current))
        response = await client.request(endpoint, path=endpoint.name, query=query)
        if not 200 <= response.status < 300:
            yield _KeysetPage(
                items=(), response=response, cursor=current, terminal=_page_refused(response)
            )
            return
        objects = _array_items(response.payload.get(field), where=field)
        if isinstance(objects, Refusal):
            yield _KeysetPage(
                items=(),
                response=response,
                cursor=current,
                terminal=_page_refused(response, reason=objects.detail),
            )
            return
        following = next_cursor(response.payload)
        if isinstance(following, Refusal):
            yield _KeysetPage(
                items=(),
                response=response,
                cursor=current,
                terminal=_page_refused(response, reason=following.detail),
            )
            return
        step = advance(
            state,
            Page(
                endpoint=endpoint.name,
                canonical_query=state.canonical_query,
                cursor=current,
                next_cursor=following,
                ids=_ids(objects),
            ),
        )
        if isinstance(step, NextQuery):
            yield _KeysetPage(items=objects, response=response, cursor=current)
            state, current = step.state, step.cursor
            continue
        yield _KeysetPage(items=objects, response=response, cursor=current, terminal=step)
        return


async def list_markets_keyset(
    client: PolymarketClient,
    *,
    clock: Clock,
    limit: int = KEYSET_LIMIT,
    cursor: str | None = None,
) -> AsyncIterator[MarketPage]:
    async for page in _walk(
        client, GAMMA_MARKETS_KEYSET, field="markets", limit=limit, cursor=cursor
    ):
        ts_recv_ms = recv_ms(clock)
        yield MarketPage(
            items=tuple(_market(item, ts_recv_ms=ts_recv_ms) for item in page.items),
            response=page.response,
            cursor=page.cursor,
            terminal=page.terminal,
        )


async def list_events_keyset(
    client: PolymarketClient,
    *,
    clock: Clock,
    limit: int = KEYSET_LIMIT,
    cursor: str | None = None,
) -> AsyncIterator[EventPage]:
    async for page in _walk(
        client, GAMMA_EVENTS_KEYSET, field="events", limit=limit, cursor=cursor
    ):
        ts_recv_ms = recv_ms(clock)
        yield EventPage(
            events=tuple(_event(item, ts_recv_ms=ts_recv_ms) for item in page.items),
            markets=_event_markets(page.items, ts_recv_ms=ts_recv_ms),
            response=page.response,
            cursor=page.cursor,
            terminal=page.terminal,
        )


def _event_markets(
    events: tuple[Mapping[str, Any] | Refusal, ...], *, ts_recv_ms: int
) -> tuple[EventMarket | Refusal, ...]:
    markets: list[EventMarket | Refusal] = []
    for event in events:
        if isinstance(event, Refusal):
            continue
        nested = event.get("markets")
        if not isinstance(nested, list):
            continue
        for market in nested:
            if isinstance(market, Mapping):
                markets.append(parse_event_market(market, ts_recv_ms=ts_recv_ms))
            else:
                markets.append(
                    Refusal(
                        reason=ReasonCode.TICK_OFF_GRID,
                        detail=f"a nested market is a {type(market).__name__}, not an object",
                    )
                )
    return tuple(markets)


def _market_results(body: object, *, clock: Clock) -> tuple[MarketVersion | Refusal, ...]:
    items = _array_items(body, where=f"the {GAMMA_MARKETS.name} body")
    if isinstance(items, Refusal):
        return (items,)
    ts_recv_ms = recv_ms(clock)
    return tuple(_market(item, ts_recv_ms=ts_recv_ms) for item in items)


async def list_markets(
    client: PolymarketClient,
    *,
    clock: Clock,
    offset: int = 0,
    limit: int | None = None,
    closed: bool | None = None,
) -> MarketPage:
    if isinstance(offset, bool) or not isinstance(offset, int) or not 0 <= offset <= MAX_OFFSET:
        raise ValueError(
            f"offset must be an integer in 0..{MAX_OFFSET}, got {offset!r}: the venue refuses a "
            "larger offset, and /markets/keyset is how the catalogue is walked past it"
        )
    query: list[tuple[str, str]] = [("offset", str(offset))]
    if limit is not None:
        query.append(("limit", str(limit)))
    if closed is not None:
        if not isinstance(closed, bool):
            raise ValueError(f"closed is a JSON boolean filter, got {closed!r}")
        query.append(("closed", "true" if closed else "false"))
    response = await client.request(GAMMA_MARKETS, path=GAMMA_MARKETS.name, query=query)
    results = _market_results(decode_body(response.raw), clock=clock)
    return MarketPage(items=results, response=response)


async def get_market(client: PolymarketClient, *, clock: Clock, market_id: str) -> MarketPage:
    key = _market_key(market_id, what="market id")
    response = await client.request(GAMMA_MARKET, path=f"{GAMMA_MARKETS.name}/{key}")
    return MarketPage(
        items=(parse_market(response.payload, ts_recv_ms=recv_ms(clock)),), response=response
    )


async def get_event(client: PolymarketClient, *, clock: Clock, event_id: str) -> EventPage:
    key = _market_key(event_id, what="event id")
    response = await client.request(GAMMA_EVENT, path=f"{GAMMA_EVENTS.name}/{key}")
    ts_recv_ms = recv_ms(clock)
    return EventPage(
        events=(parse_event(response.payload, ts_recv_ms=ts_recv_ms),),
        markets=_event_markets((response.payload,), ts_recv_ms=ts_recv_ms),
        response=response,
    )
