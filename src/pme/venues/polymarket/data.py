import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TypeVar

from pme.contracts import Refusal, Resolution
from pme.platform.clock import Clock
from pme.venues.polymarket.client import PolymarketClient, VenueResponse, decode_body, recv_ms
from pme.venues.polymarket.limits import DATA_PRICES_HISTORY, DATA_RESOLUTIONS, DATA_TOKENS
from pme.venues.polymarket.parse import (
    PricePoint,
    TokenMapping,
    parse_price_history,
    parse_resolution,
    parse_tokens,
)

__all__ = [
    "INTERVALS",
    "MAX_BUCKET_S",
    "MAX_SELECTOR_IDS",
    "MAX_WINDOW_S",
    "MIN_BUCKET_S",
    "PriceHistoryResult",
    "ResolutionResult",
    "TokenResult",
    "get_price_history",
    "get_resolutions",
    "get_tokens",
    "price_history_query",
]

INTERVALS = frozenset({"1m", "1h", "6h", "1d", "1w", "max"})
"""The documented interval values; the venue answers 422 to anything else."""

MIN_BUCKET_S = 60
"""The finest bucket_seconds the venue documents: one minute."""

MAX_BUCKET_S = 86_400
"""The coarsest bucket_seconds the venue documents: one day."""

MAX_WINDOW_S = 15 * 24 * 60 * 60
"""The longest explicit start..end window: 15 days (P7 amendment)."""

MAX_SELECTOR_IDS = 100
"""One request's id cap: no venue cap is published, and 100 fits an 8 KiB edge request line."""

_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")
"""One Data id, for all four id families: excludes /, &, =, ? and control characters."""

_CURSOR = re.compile(r"[\x21-\x7e]{1,512}")
"""A resume cursor: opaque printable ASCII, bounded at 512 characters."""

_T = TypeVar("_T")


@dataclass(frozen=True)
class TokenResult:
    tokens: tuple[TokenMapping, ...] | Refusal
    response: VenueResponse


@dataclass(frozen=True)
class ResolutionResult:
    resolution: Resolution | Refusal
    response: VenueResponse


@dataclass(frozen=True)
class PriceHistoryResult:
    points: tuple[PricePoint, ...] | Refusal
    response: VenueResponse


def data_id(value: object, *, what: str) -> str:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise ValueError(f"{what} {value!r} is not a Data id")
    return value


def parse_cursor(value: object) -> str:
    if not isinstance(value, str) or not _CURSOR.fullmatch(value):
        raise ValueError(f"cursor {value!r} is not a bounded printable ASCII string")
    return value


def epoch_seconds(value: object, *, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{what} must be non-negative epoch seconds, got {value!r}")
    return value


def parse_bucket_seconds(value: object) -> int:
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not MIN_BUCKET_S <= value <= MAX_BUCKET_S
    ):
        raise ValueError(
            f"bucket_seconds must be an integer in {MIN_BUCKET_S}..{MAX_BUCKET_S}, got {value!r}"
        )
    return value


def price_history_query(
    token_id: str,
    *,
    interval: str | None = None,
    start: int | None = None,
    end: int | None = None,
    bucket_seconds: int | None = None,
    cursor: str | None = None,
) -> tuple[tuple[str, str], ...]:
    pairs: list[tuple[str, str]] = [("token_id", data_id(token_id, what="token_id"))]
    has_window = start is not None or end is not None
    if interval is None and not has_window:
        raise ValueError("price history needs either interval or both start and end")
    if interval is not None and has_window:
        raise ValueError("interval and a start/end window name the same span; send one")
    if interval is not None:
        if interval not in INTERVALS:
            raise ValueError(f"interval {interval!r} is not one of {sorted(INTERVALS)}")
        pairs.append(("interval", interval))
    else:
        if start is None or end is None:
            raise ValueError("an explicit window needs both start and end")
        first = epoch_seconds(start, what="start")
        last = epoch_seconds(end, what="end")
        if last <= first:
            raise ValueError(f"start {first} must be before end {last}")
        span = last - first
        if span > MAX_WINDOW_S:
            raise ValueError(
                f"window is {span} s, above the {MAX_WINDOW_S} s (15 day) maximum for an "
                "explicit window; interval=max reads the whole life"
            )
        pairs.extend((("start", str(first)), ("end", str(last))))
    if bucket_seconds is not None:
        pairs.append(("bucket_seconds", str(parse_bucket_seconds(bucket_seconds))))
    if cursor is not None:
        pairs.append(("cursor", parse_cursor(cursor)))
    return tuple(pairs)


def sole_selector(chosen: Mapping[str, _T], *, names: str, identifies: str) -> tuple[str, _T]:
    if len(chosen) != 1:
        raise ValueError(f"exactly one of {names} identifies {identifies}, got {len(chosen)}")
    return next(iter(chosen.items()))


async def get_tokens(
    client: PolymarketClient,
    *,
    clock: Clock,
    token_ids: Sequence[str] = (),
    conditions: Sequence[str] = (),
) -> TokenResult:
    token_ids = tuple(token_ids)
    conditions = tuple(conditions)
    named = {"token_id": token_ids, "condition": conditions}
    chosen = {name: ids for name, ids in named.items() if ids}
    name, ids = sole_selector(chosen, names="token_id, condition", identifies="a token mapping")
    if len(ids) > MAX_SELECTOR_IDS:
        raise ValueError(
            f"{name} carries {len(ids)} ids, above the {MAX_SELECTOR_IDS} ids one request may "
            "carry; chunk it"
        )
    query = tuple((name, data_id(value, what=name)) for value in ids)
    response = await client.request(DATA_TOKENS, path=DATA_TOKENS.name, query=query, items=len(ids))
    return TokenResult(
        parse_tokens(decode_body(response.raw), ts_recv_ms=recv_ms(clock)),
        response,
    )


async def get_resolutions(
    client: PolymarketClient,
    *,
    clock: Clock,
    condition: str | None = None,
    event_id: str | None = None,
    question_id: str | None = None,
) -> ResolutionResult:
    named = {"condition": condition, "event_id": event_id, "question_id": question_id}
    given = {name: value for name, value in named.items() if value is not None}
    name, value = sole_selector(
        given, names="condition, event_id, question_id", identifies="a resolution"
    )
    query = ((name, data_id(value, what=name)),)
    response = await client.request(DATA_RESOLUTIONS, path=DATA_RESOLUTIONS.name, query=query)
    return ResolutionResult(parse_resolution(response.payload, ts_recv_ms=recv_ms(clock)), response)


async def get_price_history(
    client: PolymarketClient,
    *,
    clock: Clock,
    token_id: str,
    interval: str | None = None,
    start: int | None = None,
    end: int | None = None,
    bucket_seconds: int | None = None,
    cursor: str | None = None,
) -> PriceHistoryResult:
    query = price_history_query(
        token_id,
        interval=interval,
        start=start,
        end=end,
        bucket_seconds=bucket_seconds,
        cursor=cursor,
    )
    response = await client.request(DATA_PRICES_HISTORY, path=DATA_PRICES_HISTORY.name, query=query)
    return PriceHistoryResult(
        parse_price_history(response.payload, ts_recv_ms=recv_ms(clock)),
        response,
    )
