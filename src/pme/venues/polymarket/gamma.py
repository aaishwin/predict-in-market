import re
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from typing import Any

from pme.contracts import MarketVersion, Refusal
from pme.contracts.quantity import refuse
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
"""The keyset page size: the venue clamps limit at 100 silently; offset is never sent."""

MAX_OFFSET = 2000
"""The last offset GET /markets honours; above it the venue answers 422 (P7 amendment)."""

_ID = re.compile(r"[0-9]{1,32}")
"""A Gamma id in decimal digits, checked before it is interpolated into a path."""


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
    ids: tuple[str, ...] = ()
    next_cursor: str | None = None


@dataclass(frozen=True)
class EventPage:
    events: tuple[PolymarketEvent | Refusal, ...]
    markets: tuple[EventMarket | Refusal, ...]
    response: VenueResponse
    cursor: str | None = None
    terminal: Done | CursorStalled | PageRefused | None = None
    ids: tuple[str, ...] = ()
    next_cursor: str | None = None


def market_key(value: str, *, what: str) -> str:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise ValueError(f"{what} {value!r} is not a run of decimal digits, which is a Gamma id")
    return value


def array_items(value: object, *, where: str) -> tuple[Mapping[str, Any] | Refusal, ...] | Refusal:
    if not isinstance(value, list):
        return refuse(f"{where} is a {type(value).__name__}, not an array")
    return tuple(
        item
        if isinstance(item, Mapping)
        else refuse(f"{where}[{index}] is a {type(item).__name__}, not an object")
        for index, item in enumerate(value)
    )


def object_ids(objects: tuple[Mapping[str, Any] | Refusal, ...]) -> tuple[str, ...]:
    return tuple(
        value
        for item in objects
        if not isinstance(item, Refusal)
        for value in (item.get("id"),)
        if isinstance(value, str) and value
    )


def market_item(item: Mapping[str, Any] | Refusal, *, ts_recv_ms: int) -> MarketVersion | Refusal:
    return item if isinstance(item, Refusal) else parse_market(item, ts_recv_ms=ts_recv_ms)


def event_item(item: Mapping[str, Any] | Refusal, *, ts_recv_ms: int) -> PolymarketEvent | Refusal:
    return item if isinstance(item, Refusal) else parse_event(item, ts_recv_ms=ts_recv_ms)


def refusal_reason(response: VenueResponse) -> str:
    return classify_status(response.status, decode_envelope(response.raw)).reason


def page_refused(response: VenueResponse, *, reason: str | None = None) -> PageRefused:
    return PageRefused(response.status, reason if reason is not None else refusal_reason(response))


def parse_cursor(value: str | None) -> str | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise ValueError(f"a cursor is a non-empty string, got {type(value).__name__}")
    return value


@dataclass(frozen=True)
class KeysetPage:
    items: tuple[Mapping[str, Any] | Refusal, ...]
    response: VenueResponse
    cursor: str | None
    terminal: Done | CursorStalled | PageRefused | None = None
    ids: tuple[str, ...] = ()
    next_cursor: str | None = None


def stopped_page(
    response: VenueResponse, *, cursor: str | None, reason: str | None = None
) -> KeysetPage:
    return KeysetPage((), response, cursor, page_refused(response, reason=reason))


async def walk(
    client: PolymarketClient,
    endpoint: Endpoint,
    *,
    field: str,
    limit: int,
    cursor: str | None,
) -> AsyncIterator[KeysetPage]:
    params = (("limit", str(endpoint.clamp_limit(limit))),)
    current = parse_cursor(cursor)
    first_query = params if current is None else (*params, ("after_cursor", current))
    state = PaginationState(
        endpoint=endpoint.name,
        canonical_query=canonical_query(dict(first_query), drop=("after_cursor",)),
    )
    while True:
        query = params if current is None else (*params, ("after_cursor", current))
        page_query = canonical_query(dict(query), drop=("after_cursor",))
        response = await client.request(endpoint, path=endpoint.name, query=query)
        if not 200 <= response.status < 300:
            yield stopped_page(response, cursor=current)
            return
        objects = array_items(response.payload.get(field), where=field)
        if isinstance(objects, Refusal):
            yield stopped_page(response, cursor=current, reason=objects.detail)
            return
        following = next_cursor(response.payload)
        if isinstance(following, Refusal):
            yield stopped_page(response, cursor=current, reason=following.detail)
            return
        ids = object_ids(objects)
        step = advance(
            state,
            Page(
                endpoint=endpoint.name,
                canonical_query=page_query,
                cursor=current,
                next_cursor=following,
                ids=ids,
            ),
        )
        if isinstance(step, NextQuery):
            yield KeysetPage(objects, response, current, ids=ids, next_cursor=following)
            state, current = step.state, step.cursor
            continue
        yield KeysetPage(objects, response, current, step, ids=ids, next_cursor=following)
        return


async def list_markets_keyset(
    client: PolymarketClient,
    *,
    clock: Clock,
    limit: int = KEYSET_LIMIT,
    cursor: str | None = None,
) -> AsyncIterator[MarketPage]:
    async for page in walk(
        client, GAMMA_MARKETS_KEYSET, field="markets", limit=limit, cursor=cursor
    ):
        ts_recv_ms = recv_ms(clock)
        yield MarketPage(
            tuple(market_item(item, ts_recv_ms=ts_recv_ms) for item in page.items),
            page.response,
            page.cursor,
            page.terminal,
            page.ids,
            page.next_cursor,
        )


async def list_events_keyset(
    client: PolymarketClient,
    *,
    clock: Clock,
    limit: int = KEYSET_LIMIT,
    cursor: str | None = None,
) -> AsyncIterator[EventPage]:
    async for page in walk(client, GAMMA_EVENTS_KEYSET, field="events", limit=limit, cursor=cursor):
        ts_recv_ms = recv_ms(clock)
        yield EventPage(
            tuple(event_item(item, ts_recv_ms=ts_recv_ms) for item in page.items),
            event_markets(page.items, ts_recv_ms=ts_recv_ms),
            page.response,
            page.cursor,
            page.terminal,
            page.ids,
            page.next_cursor,
        )


def event_markets(
    events: tuple[Mapping[str, Any] | Refusal, ...], *, ts_recv_ms: int
) -> tuple[EventMarket | Refusal, ...]:
    return tuple(
        parse_event_market(market, ts_recv_ms=ts_recv_ms)
        if isinstance(market, Mapping)
        else refuse(f"a nested market is a {type(market).__name__}, not an object")
        for event in events
        if isinstance(event, Mapping)
        for markets in (event.get("markets"),)
        if isinstance(markets, list)
        for market in markets
    )


def market_results(body: object, *, clock: Clock) -> tuple[MarketVersion | Refusal, ...]:
    items = array_items(body, where=f"the {GAMMA_MARKETS.name} body")
    if isinstance(items, Refusal):
        return (items,)
    ts_recv_ms = recv_ms(clock)
    return tuple(market_item(item, ts_recv_ms=ts_recv_ms) for item in items)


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
    if closed is not None and not isinstance(closed, bool):
        raise ValueError(f"closed is a JSON boolean filter, got {closed!r}")
    query = [("offset", str(offset))]
    query += [("limit", str(limit))] if limit is not None else []
    query += [("closed", str(closed).lower())] if closed is not None else []
    response = await client.request(GAMMA_MARKETS, path=GAMMA_MARKETS.name, query=query)
    return MarketPage(market_results(decode_body(response.raw), clock=clock), response)


async def get_market(client: PolymarketClient, *, clock: Clock, market_id: str) -> MarketPage:
    key = market_key(market_id, what="market id")
    response = await client.request(GAMMA_MARKET, path=f"{GAMMA_MARKETS.name}/{key}")
    return MarketPage((parse_market(response.payload, ts_recv_ms=recv_ms(clock)),), response)


async def get_event(client: PolymarketClient, *, clock: Clock, event_id: str) -> EventPage:
    key = market_key(event_id, what="event id")
    response = await client.request(GAMMA_EVENT, path=f"{GAMMA_EVENTS.name}/{key}")
    ts_recv_ms = recv_ms(clock)
    return EventPage(
        (parse_event(response.payload, ts_recv_ms=ts_recv_ms),),
        event_markets((response.payload,), ts_recv_ms=ts_recv_ms),
        response,
    )
