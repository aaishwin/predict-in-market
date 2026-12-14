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
    payload = [endpoint, canonical_query, first_item_id, last_item_id, item_count]
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def canonical_query(params: Mapping[str, str], *, drop: tuple[str, ...] = ("cursor",)) -> str:
    return "&".join(f"{name}={params[name]}" for name in sorted(params) if name not in drop)


class ExhaustedReason(StrEnum):
    CURSOR_EMPTY = "CURSOR_EMPTY"
    SINGLE_FETCH = "SINGLE_FETCH"


@dataclass(frozen=True)
class Page:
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
        return page_fingerprint(
            self.endpoint, self.canonical_query, self.first_id, self.last_id, self.item_count
        )


@dataclass(frozen=True)
class PaginationState:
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
    state: PaginationState
    cursor: str


@dataclass(frozen=True)
class Done:
    state: PaginationState
    exhausted_reason: ExhaustedReason


@dataclass(frozen=True)
class CursorStalled:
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
