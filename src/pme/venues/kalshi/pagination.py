from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from typing import Any

from pme.contracts import Refusal
from pme.contracts.quantity import refuse
from pme.platform.pagination import (
    CursorStalled,
    Done,
    ExhaustedReason,
    NextQuery,
    Page,
    PaginationState,
    advance,
    canonical_query,
    page_fingerprint,
)
from pme.venues.kalshi.client import (
    KalshiClient,
    KalshiResponse,
    QueryValue,
    classify_status,
    decode_error,
    single_fetch_reason,
    wire_query,
)
from pme.venues.kalshi.limits import EVENTS, MARKETS, SERIES_LIST, Endpoint

__all__ = [
    "CursorStalled",
    "Done",
    "ExhaustedReason",
    "KalshiPage",
    "NextQuery",
    "Page",
    "PageRefused",
    "PaginationState",
    "advance",
    "canonical_query",
    "page_fingerprint",
    "parse_cursor",
    "walk_events",
    "walk_markets",
    "walk_series",
]


@dataclass(frozen=True)
class PageRefused:
    status: int
    reason: str


@dataclass(frozen=True)
class KalshiPage:
    items: tuple[Mapping[str, Any] | Refusal, ...]
    ids: tuple[str, ...]
    response: KalshiResponse
    cursor: str | None
    next_cursor: str | None
    terminal: Done | CursorStalled | PageRefused | None = None
    exhausted_reason: ExhaustedReason | None = None


def parse_cursor(value: str | None) -> str | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise ValueError(f"a cursor is a non-empty string, got {type(value).__name__}")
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


def payload_cursor(payload: Mapping[str, Any]) -> str | Refusal | None:
    value = payload.get("cursor")
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        return refuse(f"cursor is a {type(value).__name__}, not a string")
    return value


def item_ids(items: tuple[Mapping[str, Any] | Refusal, ...], *, id_field: str) -> tuple[str, ...]:
    return tuple(
        value
        for item in items
        if not isinstance(item, Refusal)
        for value in (item.get(id_field),)
        if isinstance(value, str) and value
    )


def refusal_reason(response: KalshiResponse) -> str:
    error_code, _message = decode_error(response.raw, response.status)
    return classify_status(response.status, error_code).reason


def stopped_page(
    response: KalshiResponse,
    *,
    cursor: str | None,
    reason: str,
    exhausted_reason: ExhaustedReason | None,
) -> KalshiPage:
    return KalshiPage(
        items=(),
        ids=(),
        response=response,
        cursor=cursor,
        next_cursor=None,
        terminal=PageRefused(response.status, reason),
        exhausted_reason=exhausted_reason,
    )


def query_string(endpoint: Endpoint, query: Mapping[str, QueryValue]) -> str:
    grouped: dict[str, list[str]] = {}
    for name, value in wire_query(endpoint, query):
        grouped.setdefault(name, []).append(value)
    return canonical_query({name: ",".join(values) for name, values in grouped.items()})


async def walk(
    client: KalshiClient,
    endpoint: Endpoint,
    *,
    field: str,
    id_field: str,
    cursor: str | None,
    limit: int | None,
    query: Mapping[str, QueryValue] | None,
) -> AsyncIterator[KalshiPage]:
    params: dict[str, QueryValue] = dict(query or {})
    for reserved in ("cursor", "limit"):
        if reserved in params:
            raise ValueError(
                f"{endpoint.name}: pass {reserved}= to the walker, not in its extra query"
            )
    resolved_limit = endpoint.clamp_limit(limit)
    if resolved_limit is not None:
        params["limit"] = resolved_limit
    canonical = query_string(endpoint, params)
    state = PaginationState(endpoint=endpoint.name, canonical_query=canonical)
    exhausted_reason = single_fetch_reason(params)
    current = parse_cursor(cursor)
    while True:
        request_query: dict[str, QueryValue] = dict(params)
        if current is not None:
            request_query["cursor"] = current
        response = await client.get(endpoint, query=request_query)
        if not 200 <= response.status < 300:
            yield stopped_page(
                response,
                cursor=current,
                reason=refusal_reason(response),
                exhausted_reason=exhausted_reason,
            )
            return
        items = array_items(response.payload.get(field), where=field)
        if isinstance(items, Refusal):
            yield stopped_page(
                response,
                cursor=current,
                reason=items.detail,
                exhausted_reason=exhausted_reason,
            )
            return
        following = payload_cursor(response.payload)
        if isinstance(following, Refusal):
            yield stopped_page(
                response,
                cursor=current,
                reason=following.detail,
                exhausted_reason=exhausted_reason,
            )
            return
        ids = item_ids(items, id_field=id_field)
        step = advance(
            state,
            Page(
                endpoint=endpoint.name,
                canonical_query=canonical,
                cursor=current,
                next_cursor=following,
                ids=ids,
                exhausted_reason=exhausted_reason,
            ),
        )
        if isinstance(step, NextQuery):
            yield KalshiPage(
                items=items,
                ids=ids,
                response=response,
                cursor=current,
                next_cursor=following,
                exhausted_reason=exhausted_reason,
            )
            state, current = step.state, step.cursor
            continue
        yield KalshiPage(
            items=items,
            ids=ids,
            response=response,
            cursor=current,
            next_cursor=following,
            terminal=step,
            exhausted_reason=exhausted_reason,
        )
        return


async def walk_markets(
    client: KalshiClient,
    *,
    cursor: str | None = None,
    limit: int | None = None,
    query: Mapping[str, QueryValue] | None = None,
) -> AsyncIterator[KalshiPage]:
    async for page in walk(
        client, MARKETS, field="markets", id_field="ticker", cursor=cursor, limit=limit, query=query
    ):
        yield page


async def walk_events(
    client: KalshiClient,
    *,
    cursor: str | None = None,
    limit: int | None = None,
    query: Mapping[str, QueryValue] | None = None,
) -> AsyncIterator[KalshiPage]:
    async for page in walk(
        client,
        EVENTS,
        field="events",
        id_field="event_ticker",
        cursor=cursor,
        limit=limit,
        query=query,
    ):
        yield page


async def walk_series(
    client: KalshiClient,
    *,
    cursor: str | None = None,
    limit: int | None = None,
    query: Mapping[str, QueryValue] | None = None,
) -> AsyncIterator[KalshiPage]:
    async for page in walk(
        client,
        SERIES_LIST,
        field="series",
        id_field="ticker",
        cursor=cursor,
        limit=limit,
        query=query,
    ):
        yield page
