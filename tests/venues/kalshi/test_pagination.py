"""The pagination guard: fingerprint stability, and the two stalls it must catch.

No asyncio, no `httpx`, no fixtures on disk: `advance` is pure, so every case here is a
literal `Page` folded into a literal `PaginationState`.

`ARG` is the canonical query the real client builds for `/markets?limit=100&status=active`;
using one string everywhere keeps the mismatch check out of the way of the stall cases.
"""

import pytest

from pme.venues.kalshi.pagination import (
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

ENDPOINT = "/markets"
ARG = "limit=100&status=active"


def _state(pages: int = 0) -> PaginationState:
    return PaginationState(endpoint=ENDPOINT, canonical_query=ARG, pages=pages)


def _page(ids: tuple[str, ...], cursor: str | None, next_cursor: str | None) -> Page:
    return Page(
        endpoint=ENDPOINT,
        canonical_query=ARG,
        cursor=cursor,
        next_cursor=next_cursor,
        ids=ids,
    )


def test_fingerprint_is_stable_and_64_hex_characters() -> None:
    first = page_fingerprint(ENDPOINT, ARG, "A", "C", 3)
    assert first == page_fingerprint(ENDPOINT, ARG, "A", "C", 3)
    assert len(first) == 64
    assert set(first) <= set("0123456789abcdef")


def test_fingerprint_changes_when_any_one_field_changes() -> None:
    """Each of the five inputs is load-bearing; a field the hash ignores detects nothing."""
    base = page_fingerprint(ENDPOINT, ARG, "A", "C", 3)
    assert base != page_fingerprint("/markets/trades", ARG, "A", "C", 3)
    assert base != page_fingerprint(ENDPOINT, "limit=10&status=active", "A", "C", 3)
    assert base != page_fingerprint(ENDPOINT, ARG, "B", "C", 3)
    assert base != page_fingerprint(ENDPOINT, ARG, "A", "D", 3)
    assert base != page_fingerprint(ENDPOINT, ARG, "A", "C", 4)
    assert base != page_fingerprint(ENDPOINT, ARG, None, "C", 3)


def test_canonical_query_drops_the_cursor_and_ignores_insertion_order() -> None:
    assert canonical_query({"b": "2", "a": "1", "cursor": "x"}) == "a=1&b=2"
    assert canonical_query({"cursor": "y", "a": "1", "b": "2"}) == "a=1&b=2"


def test_canonical_query_keeps_values_it_cannot_re_encode() -> None:
    """The caller already built the wire form; re-encoding would hash a different string."""
    assert canonical_query({"tickers": "A,B", "limit": "100"}) == "limit=100&tickers=A,B"


def test_a_cursor_that_replays_page_one_stalls_after_one_next_query() -> None:
    """P6 fact: `/markets` returns 200 with page 1 for a cursor it does not honour."""
    state = _state()
    page = _page(("A", "B"), "c1", "c1")
    results: list[NextQuery | Done | CursorStalled] = []

    for _ in range(5):
        result = advance(state, page)
        results.append(result)
        if not isinstance(result, NextQuery):
            break
        # The venue hands back the same cursor, so the next request asks for it again.
        state, page = result.state, _page(("A", "B"), result.cursor, "c1")

    assert len([r for r in results if isinstance(r, NextQuery)]) == 1
    final = results[-1]
    assert isinstance(final, CursorStalled)
    assert final.reason == "repeated_page"


def test_a_cursor_replaying_different_ids_stalls_on_no_new_ids() -> None:
    """A dropped or reordered market moves `first_id`, so the fingerprint alone misses it."""
    first = _page(("A", "B"), "c1", "c2")
    step = advance(_state(), first)
    assert isinstance(step, NextQuery)

    # Same rows in a different order: first_id and last_id swap, so the fingerprint moves.
    replay = _page(("B", "A"), "c1", "c2")
    result = advance(step.state, replay)
    assert isinstance(result, CursorStalled)
    assert result.reason == "no_new_ids"
    assert replay.fingerprint() != first.fingerprint()


def test_an_unpaged_fetch_reports_single_fetch_not_cursor_empty() -> None:
    """An `event_ticker`-only fetch is never paged, and the venue never says so."""
    page = Page(
        endpoint=ENDPOINT,
        canonical_query="event_ticker=EV1",
        cursor=None,
        next_cursor="ignored",
        ids=("A", "B"),
        exhausted_reason=ExhaustedReason.SINGLE_FETCH,
    )
    state = PaginationState(endpoint=ENDPOINT, canonical_query="event_ticker=EV1")
    result = advance(state, page)
    assert isinstance(result, Done)
    assert result.exhausted_reason is ExhaustedReason.SINGLE_FETCH


def test_a_two_page_walk_ends_on_cursor_empty_with_every_id_seen() -> None:
    first = advance(_state(), _page(("A", "B"), None, "c1"))
    assert isinstance(first, NextQuery)
    second = advance(first.state, _page(("C",), "c1", None))
    assert isinstance(second, Done)
    assert second.exhausted_reason is ExhaustedReason.CURSOR_EMPTY
    assert second.state.pages == 2
    assert second.state.seen_ids == frozenset({"A", "B", "C"})


def test_a_page_with_an_empty_next_cursor_is_done() -> None:
    result = advance(_state(), _page(("A",), None, ""))
    assert isinstance(result, Done)
    assert result.exhausted_reason is ExhaustedReason.CURSOR_EMPTY


def test_an_unchanged_next_cursor_is_not_a_stall_while_ids_advance() -> None:
    """A venue handing back the same cursor with new rows is its own quirk, not a stall."""
    first = advance(_state(), _page(("A", "B"), None, "c1"))
    assert isinstance(first, NextQuery)
    second = advance(first.state, _page(("C", "D"), "c1", "c1"))
    assert isinstance(second, NextQuery)
    assert second.cursor == "c1"


def test_a_page_from_a_different_query_is_refused() -> None:
    page = Page(
        endpoint=ENDPOINT,
        canonical_query="limit=10&status=active",
        cursor="c1",
        next_cursor="c2",
        ids=("A",),
    )
    with pytest.raises(ValueError, match="does not match"):
        advance(_state(), page)


def test_a_page_without_an_endpoint_or_query_is_refused() -> None:
    with pytest.raises(ValueError, match="endpoint"):
        Page(endpoint="", canonical_query=ARG, cursor=None, next_cursor=None, ids=())
    with pytest.raises(ValueError, match="canonical query"):
        Page(endpoint=ENDPOINT, canonical_query="", cursor=None, next_cursor=None, ids=())
