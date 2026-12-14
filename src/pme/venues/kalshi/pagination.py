"""The cursor guard: decide what to ask for next, or that the cursor stopped moving.

Two venue facts drive the shape and neither is guessable from a path name:

* `/markets`, `/markets/trades` and `/historical/markets` answer **200 with page 1** for a
  cursor they do not honour, while only `/events` returns 400. A loop that trusts
  `next_cursor` alone therefore re-reads page 1 forever and looks like a healthy sync;
* an `event_ticker`-only or `tickers`-only request is never paged. The venue would return
  page 1 for any cursor, so the caller states `SINGLE_FETCH` up front instead of the guard
  inferring exhaustedness from a silent replay.

Two independent checks catch a stalled cursor. A repeated page with a dropped or reordered
market keeps the same cursor but changes `first_id`, so the fingerprint moves and only a
zero-new-ids check sees it; a venue that honours the cursor yet replays stale rows
advances the cursor, so only the `(cursor, fingerprint)` pair check sees that one.

Everything here is pure: no `httpx`, no clock, no I/O. The caller runs the loop, logs the
`CursorStalled` value and decides whether to restart or record a gap.
"""

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum


def page_fingerprint(
    endpoint: str,
    canonical_query: str,
    first_item_id: str | None,
    last_item_id: str | None,
    item_count: int,
) -> str:
    """`sha256` over the five page-defining fields, canonical JSON, hex.

    This detects a cursor that stops advancing and nothing else. It is **not** a dedupe
    key: a page whose prices moved is a real new capture and must be written, and bronze
    is an append-only log. The payload is a list rather than an object so the field order
    is fixed by position and no key sorting can hide a swap.
    """
    payload = [endpoint, canonical_query, first_item_id, last_item_id, item_count]
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def canonical_query(params: Mapping[str, str], *, drop: tuple[str, ...] = ("cursor",)) -> str:
    """The query string a fingerprint covers: sorted by name, `k=v`, `&`-joined, no `?`.

    The cursor is dropped by default because it changes on every page by definition; a
    fingerprint that hashed it could never match, and the pair check would never fire.

    Values are not re-encoded: the caller has already built them for the wire, and
    encoding again would hash a string that differs from the one sent.
    """
    return "&".join(f"{name}={params[name]}" for name in sorted(params) if name not in drop)


class ExhaustedReason(StrEnum):
    """Why a walk stopped. There is no third reason."""

    CURSOR_EMPTY = "CURSOR_EMPTY"
    SINGLE_FETCH = "SINGLE_FETCH"


@dataclass(frozen=True)
class Page:
    """One page as fetched, with the cursor it was requested by."""

    endpoint: str
    canonical_query: str
    cursor: str | None
    next_cursor: str | None
    ids: tuple[str, ...]
    exhausted_reason: ExhaustedReason | None = None

    def __post_init__(self) -> None:
        if not self.endpoint:
            raise ValueError("a page needs an endpoint")
        if not self.canonical_query:
            raise ValueError(f"{self.endpoint}: a page needs its canonical query")

    @property
    def item_count(self) -> int:
        return len(self.ids)

    @property
    def first_id(self) -> str | None:
        return self.ids[0] if self.ids else None

    @property
    def last_id(self) -> str | None:
        return self.ids[-1] if self.ids else None

    def fingerprint(self) -> str:
        """The fingerprint of this page's own fields."""
        return page_fingerprint(
            self.endpoint, self.canonical_query, self.first_id, self.last_id, self.item_count
        )


@dataclass(frozen=True)
class PaginationState:
    """What one walk has already seen; carried forward by value, never mutated."""

    endpoint: str
    canonical_query: str
    seen_pairs: frozenset[tuple[str | None, str]] = frozenset()
    seen_ids: frozenset[str] = frozenset()
    pages: int = 0

    def __post_init__(self) -> None:
        if not self.endpoint:
            raise ValueError("a walk needs an endpoint")
        if not self.canonical_query:
            raise ValueError(f"{self.endpoint}: a walk needs its canonical query")
        if self.pages < 0:
            raise ValueError(f"{self.endpoint}: page count {self.pages} is negative")


@dataclass(frozen=True)
class NextQuery:
    """Ask for `cursor` next."""

    state: PaginationState
    cursor: str


@dataclass(frozen=True)
class Done:
    """The walk ended; `exhausted_reason` says which way."""

    state: PaginationState
    exhausted_reason: ExhaustedReason


@dataclass(frozen=True)
class CursorStalled:
    """The cursor stopped advancing. A returned value, not an exception: the caller decides
    whether a stall is a restart, a gap to record, or a reason to log and stop.
    """

    state: PaginationState
    cursor: str | None
    fingerprint: str
    reason: str

    def __str__(self) -> str:
        return (
            f"{self.state.endpoint}: page {self.state.pages} stalled at cursor "
            f"{self.cursor!r} ({self.reason})"
        )


def advance(state: PaginationState, page: Page) -> NextQuery | Done | CursorStalled:
    """Fold one fetched page into `state` and return the next step.

    Rule order matters. An explicit `exhausted_reason` wins over every comparison, so an
    unpaged fetch reports `SINGLE_FETCH` and never `CURSOR_EMPTY`. An unchanged
    `next_cursor` is not a stall by itself: the venue may hand back the same cursor while
    making progress, and only the next page can tell.
    """
    if page.endpoint != state.endpoint:
        raise ValueError(f"page from {page.endpoint} cannot advance a walk over {state.endpoint}")
    if page.canonical_query != state.canonical_query:
        raise ValueError(
            f"{page.endpoint}: page query {page.canonical_query!r} does not match "
            f"walk query {state.canonical_query!r}"
        )

    if page.exhausted_reason is not None:
        return Done(state=state, exhausted_reason=page.exhausted_reason)

    fingerprint = page.fingerprint()
    pair = (page.cursor, fingerprint)
    next_state = PaginationState(
        endpoint=state.endpoint,
        canonical_query=state.canonical_query,
        seen_pairs=state.seen_pairs | {pair},
        seen_ids=state.seen_ids | set(page.ids),
        pages=state.pages + 1,
    )

    if pair in state.seen_pairs:
        return CursorStalled(
            state=next_state, cursor=page.cursor, fingerprint=fingerprint, reason="repeated_page"
        )
    if page.cursor is not None and not set(page.ids) - state.seen_ids:
        return CursorStalled(
            state=next_state, cursor=page.cursor, fingerprint=fingerprint, reason="no_new_ids"
        )

    if not page.next_cursor:
        return Done(state=next_state, exhausted_reason=ExhaustedReason.CURSOR_EMPTY)
    return NextQuery(state=next_state, cursor=page.next_cursor)
