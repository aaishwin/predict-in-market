import asyncio
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass

import pytest
from fakes import (
    FailingWriter,
    FakeJournal,
    FakePage,
    FakeRefusal,
    RecordingWriter,
    SegmentWriter,
    done,
    page,
    stalled,
)

from pme.contracts.enums import PipelineMode
from pme.ingest.checkpoint import MAX_RUN_STAMP_ATTEMPTS, CheckpointState, claim_run_stamp
from pme.ingest.poller import Walk, WalkResult, page_fingerprint_of, run_walk
from pme.platform.clock import FakeClock
from pme.platform.pagination import page_fingerprint

TS_RECV_S = 1_765_791_600.123
TS_RECV_MS = int(TS_RECV_S * 1000)

WALK = Walk(
    venue="kalshi",
    endpoint="/markets",
    canonical_query="limit=100",
    channel="rest_markets",
    route="/markets",
    check_name="kalshi.rest_markets",
    partition_key="limit=100",
)

Script = Callable[[str | None], list[FakePage]]

AnyWriter = RecordingWriter | FailingWriter | SegmentWriter


@dataclass(frozen=True)
class Run:
    result: WalkResult
    journal: FakeJournal
    writer: AnyWriter
    cursors: list[str | None]
    yielded: list[FakePage]


def run(
    script: Script,
    *,
    walk: Walk = WALK,
    journal: FakeJournal | None = None,
    writer: AnyWriter | None = None,
    clock: FakeClock | None = None,
    should_stop: Callable[[], bool] | None = None,
    mode: PipelineMode = PipelineMode.LIVE,
) -> Run:
    journal = journal if journal is not None else FakeJournal()
    writer = writer if writer is not None else RecordingWriter()
    clock = clock if clock is not None else FakeClock(now=TS_RECV_S)
    cursors: list[str | None] = []
    yielded: list[FakePage] = []

    async def iterate(cursor: str | None) -> AsyncIterator[FakePage]:
        cursors.append(cursor)
        for item in script(cursor):
            yielded.append(item)
            yield item

    result = asyncio.run(
        run_walk(
            walk=walk,
            pages=iterate,
            writer=writer,
            journal=journal,
            clock=clock,
            mode=mode,
            should_stop=should_stop,
        )
    )
    return Run(result=result, journal=journal, writer=writer, cursors=cursors, yielded=yielded)


class FailOnSave(FakeJournal):
    def __init__(self, fail_at: int) -> None:
        super().__init__()
        self.fail_at = fail_at
        self.calls = 0

    def save_page(
        self,
        walk: Walk,
        *,
        cursor: str | None,
        last_fingerprint: str | None,
        pages: int,
        updated_at_ms: int,
    ) -> None:
        self.calls += 1
        if self.calls == self.fail_at:
            raise RuntimeError("crash between the bronze write and the checkpoint commit")
        super().save_page(
            walk,
            cursor=cursor,
            last_fingerprint=last_fingerprint,
            pages=pages,
            updated_at_ms=updated_at_ms,
        )


def three_page_script(cursor: str | None) -> list[FakePage]:
    return [
        page(("A", "B"), next_cursor="c1"),
        page(("C",), cursor="c1", next_cursor="c2"),
        page(("D",), cursor="c2", terminal=done()),
    ]


def test_a_complete_walk_writes_each_page_commits_each_advance_and_sets_the_baseline() -> None:
    script: Script = three_page_script
    wire = run(script)

    assert wire.cursors == [None]
    assert len(wire.writer.frames) == 3
    assert [save["cursor"] for save in wire.journal.saves] == ["c1", "c2"]
    assert [save["pages"] for save in wire.journal.saves] == [1, 2]
    assert all(save["updated_at_ms"] == TS_RECV_MS for save in wire.journal.saves)
    assert wire.journal.saves[0]["last_fingerprint"] == page_fingerprint(
        "/markets", "limit=100", "A", "B", 2
    )
    finish = wire.journal.finishes[0]
    assert finish["status"] == "OK"
    assert finish["items_seen"] == 4
    assert finish["checkpoint"] == "complete"
    assert finish["write_baseline"] is True
    assert finish["degraded_reason"] is None
    assert finish["mode"] is PipelineMode.LIVE
    assert wire.result == WalkResult(
        check_name="kalshi.rest_markets",
        status="OK",
        items_seen=4,
        pages=3,
        degraded_reason=None,
        complete=True,
        ids=("A", "B", "C", "D"),
    )
    state = wire.journal.state(WALK)
    assert state is not None
    assert state.completed_at_ms == TS_RECV_MS
    assert state.cursor is None


def test_the_frame_is_the_route_sentinel_with_the_exact_response_bytes() -> None:
    raw = b'{"markets": [{"ticker": "A"}], "cursor": ""}'
    wire = run(lambda cursor: [page(("A",), raw=raw, terminal=done())])

    assert len(wire.writer.frames) == 1
    frame = wire.writer.frames[0]
    assert frame.market_id == "kalshi:/markets"
    assert frame.payload == raw
    assert isinstance(frame.payload, bytes)
    assert frame.ts_recv_ms == TS_RECV_MS
    assert frame.ts_exchange_ms is None
    assert frame.conn_epoch == 0
    assert frame.seq is None
    assert frame.clock_value == ""


def test_an_incomplete_checkpoint_resumes_from_its_saved_cursor_and_page_count() -> None:
    journal = FakeJournal()
    journal.states[(WALK.venue, WALK.endpoint, WALK.canonical_query)] = CheckpointState(
        cursor="c7", last_fingerprint="previous", pages=5, completed_at_ms=None
    )

    def script(cursor: str | None) -> list[FakePage]:
        if cursor != "c7":
            return []
        return [
            page(("X",), cursor=cursor, next_cursor="c8"),
            page(("Y",), cursor="c8", terminal=done()),
        ]

    wire = run(script, journal=journal)

    assert wire.cursors == ["c7"]
    assert len(wire.writer.frames) == 2
    assert wire.journal.saves[0]["cursor"] == "c8"
    assert wire.journal.saves[0]["pages"] == 6
    finish = wire.journal.finishes[0]
    assert finish["items_seen"] == 2
    assert finish["checkpoint"] == "complete"
    assert finish["write_baseline"] is False
    assert wire.result.complete is True
    assert wire.result.pages == 7


def test_a_completed_checkpoint_starts_the_next_run_at_page_one_again() -> None:
    journal = FakeJournal()
    journal.states[(WALK.venue, WALK.endpoint, WALK.canonical_query)] = CheckpointState(
        cursor=None, last_fingerprint="previous", pages=9, completed_at_ms=1_000
    )
    wire = run(lambda cursor: [page(("A",), terminal=done())], journal=journal)

    assert wire.cursors == [None]
    finish = wire.journal.finishes[0]
    assert finish["checkpoint"] == "complete"
    assert finish["write_baseline"] is True
    assert wire.result.pages == 1


def test_a_stalled_page_is_not_written_and_the_checkpoint_resets_for_page_one() -> None:
    wire = run(
        lambda cursor: [
            page(("A", "B"), next_cursor="c1"),
            page(("A", "B"), cursor="c1", next_cursor="c1", terminal=stalled()),
        ]
    )

    assert len(wire.writer.frames) == 1
    assert len(wire.journal.saves) == 1
    finish = wire.journal.finishes[0]
    assert finish["status"] == "DEGRADED"
    assert finish["degraded_reason"] == "duplicate_page_ids"
    assert finish["checkpoint"] == "reset"
    assert finish["write_baseline"] is False
    assert finish["items_seen"] == 2
    assert wire.result.status == "DEGRADED"
    assert wire.result.complete is False
    assert wire.result.degraded_reason == "duplicate_page_ids"
    state = wire.journal.state(WALK)
    assert state is not None
    assert state.completed_at_ms == TS_RECV_MS
    assert state.cursor is None


def test_a_refused_page_is_not_written_and_degrades_with_its_http_status() -> None:
    wire = run(
        lambda cursor: [
            page(("A",), next_cursor="c1"),
            page(
                (),
                cursor="c1",
                terminal=FakeRefusal(status=400, reason="400: the request is refused"),
            ),
        ]
    )

    assert len(wire.writer.frames) == 1
    finish = wire.journal.finishes[0]
    assert finish["status"] == "DEGRADED"
    assert finish["degraded_reason"] == "http_400"
    assert finish["checkpoint"] == "reset"
    assert finish["write_baseline"] is False
    assert finish["items_seen"] == 1
    assert wire.result.complete is False
    assert wire.result.degraded_reason == "http_400"


def test_should_stop_after_a_committed_page_keeps_the_checkpoint_and_requests_no_more_pages() -> (
    None
):
    wire = run(
        lambda cursor: [
            page(("A",), next_cursor="c1"),
            page(("B",), cursor="c1", next_cursor="c2"),
            page(("C",), cursor="c2", terminal=done()),
        ],
        should_stop=lambda: True,
    )

    assert [item.ids for item in wire.yielded] == [("A",)]
    assert len(wire.writer.frames) == 1
    assert wire.journal.saves[0]["cursor"] == "c1"
    finish = wire.journal.finishes[0]
    assert finish["status"] == "STOPPED"
    assert finish["checkpoint"] == "keep"
    assert finish["write_baseline"] is False
    assert wire.result.complete is False
    assert wire.result.status == "STOPPED"
    state = wire.journal.state(WALK)
    assert state is not None
    assert state.completed_at_ms is None
    assert state.cursor == "c1"
    assert state.pages == 1


def test_should_stop_on_the_terminal_page_still_records_the_walk_complete() -> None:
    wire = run(lambda cursor: [page(("A",), terminal=done())], should_stop=lambda: True)

    finish = wire.journal.finishes[0]
    assert finish["status"] == "OK"
    assert finish["checkpoint"] == "complete"
    assert finish["write_baseline"] is True
    assert wire.result.complete is True


def test_a_crash_between_the_bronze_write_and_the_checkpoint_commit_refetches_only_that_page() -> (
    None
):
    raw = [b"page-1", b"page-2", b"page-3"]
    pages = [
        page(("A",), raw=raw[0], next_cursor="c1"),
        page(("B",), raw=raw[1], cursor="c1", next_cursor="c2"),
        page(("C",), raw=raw[2], cursor="c2", terminal=done()),
    ]
    crashing = FailOnSave(fail_at=2)
    writer = RecordingWriter()
    with pytest.raises(RuntimeError, match="crash"):
        run(lambda cursor: pages if cursor is None else [], journal=crashing, writer=writer)

    assert [frame.payload for frame in writer.frames] == raw[:2]
    recorded = crashing.state(WALK)
    assert recorded is not None
    assert recorded.cursor == "c1"
    assert recorded.pages == 1

    replay = FakeJournal(states=dict(crashing.states))
    second = run(lambda cursor: pages[1:] if cursor == "c1" else [], journal=replay, writer=writer)

    assert [item.ids for item in second.yielded] == [("B",), ("C",)]
    # Page 1 was committed, so only the uncommitted page 2 is written a second time.
    assert [frame.payload for frame in writer.frames] == [raw[0], raw[1], raw[1], raw[2]]
    assert second.result.complete is True
    assert second.result.items_seen == 2


def test_duplicate_ids_across_pages_are_counted_once() -> None:
    wire = run(
        lambda cursor: [
            page(("A", "B"), next_cursor="c1"),
            page(("B", "C"), cursor="c1", terminal=done()),
        ]
    )

    assert wire.result.items_seen == 3
    assert wire.result.ids == ("A", "B", "C")
    assert wire.journal.finishes[0]["items_seen"] == 3


def test_a_walk_that_saw_no_items_writes_no_baseline() -> None:
    wire = run(lambda cursor: [page((), terminal=done())])

    finish = wire.journal.finishes[0]
    assert finish["items_seen"] == 0
    assert finish["write_baseline"] is False
    assert wire.result.complete is True


def test_a_page_iterator_that_ends_without_a_terminal_fails_loudly() -> None:
    with pytest.raises(RuntimeError, match="terminal"):
        run(lambda cursor: [page(("A",), next_cursor="c1")])


def test_a_failed_bronze_write_degrades_without_advancing_the_checkpoint() -> None:
    wire = run(
        lambda cursor: [
            page(("A",), next_cursor="c1"),
            page(("B",), cursor="c1", terminal=done()),
        ],
        writer=FailingWriter(),
    )

    assert [item.ids for item in wire.yielded] == [("A",)]
    assert wire.journal.saves == []
    assert wire.journal.state(WALK) is None
    finish = wire.journal.finishes[0]
    assert finish["status"] == "DEGRADED"
    assert finish["degraded_reason"] == "bronze_write_failed"
    assert finish["checkpoint"] == "keep"
    assert finish["write_baseline"] is False
    assert finish["items_seen"] == 0
    assert finish["pages"] == 0
    assert wire.result == WalkResult(
        check_name="kalshi.rest_markets",
        status="DEGRADED",
        items_seen=0,
        pages=0,
        degraded_reason="bronze_write_failed",
        complete=False,
        ids=(),
    )


def test_a_failed_bronze_write_mid_walk_keeps_the_previous_checkpoint() -> None:
    wire = run(
        lambda cursor: [
            page(("A",), next_cursor="c1"),
            page(("B",), cursor="c1", next_cursor="c2"),
            page(("C",), cursor="c2", terminal=done()),
        ],
        writer=FailingWriter(succeed_before=1),
    )

    assert len(wire.writer.frames) == 2
    assert [save["cursor"] for save in wire.journal.saves] == ["c1"]
    finish = wire.journal.finishes[0]
    assert finish["status"] == "DEGRADED"
    assert finish["degraded_reason"] == "bronze_write_failed"
    assert finish["checkpoint"] == "keep"
    assert finish["write_baseline"] is False
    assert finish["items_seen"] == 1
    assert finish["pages"] == 1
    assert wire.result.complete is False
    assert wire.result.pages == 1
    state = wire.journal.state(WALK)
    assert state is not None
    assert state.completed_at_ms is None
    assert state.cursor == "c1"
    assert state.pages == 1


def test_a_failed_bronze_write_after_a_resume_keeps_the_resumed_checkpoint() -> None:
    # A skipped partition maintenance fails the resumed page's insert: the saved cursor
    # stays on the row so the next run refetches that page.
    journal = FakeJournal()
    journal.states[(WALK.venue, WALK.endpoint, WALK.canonical_query)] = CheckpointState(
        cursor="c7", last_fingerprint="previous", pages=5, completed_at_ms=None
    )
    wire = run(
        lambda cursor: [page(("X",), cursor=cursor, next_cursor="c8")],
        journal=journal,
        writer=FailingWriter(),
    )

    assert wire.journal.saves == []
    state = wire.journal.state(WALK)
    assert state is not None
    assert state.cursor == "c7"
    assert state.pages == 5
    assert state.completed_at_ms is None
    finish = wire.journal.finishes[0]
    assert finish["status"] == "DEGRADED"
    assert finish["degraded_reason"] == "bronze_write_failed"
    assert finish["checkpoint"] == "keep"
    assert finish["write_baseline"] is False
    assert finish["pages"] == 5


def test_a_persisted_segment_from_a_duplicate_write_is_still_a_healthy_run() -> None:
    writer = SegmentWriter()
    wire = run(
        lambda cursor: [
            page(("A",), next_cursor="c1"),
            page(("B",), cursor="c1", terminal=done()),
        ],
        writer=writer,
    )

    assert [segment.object_key for segment in writer.segments] == ["0", "0"]
    finish = wire.journal.finishes[0]
    assert finish["status"] == "OK"
    assert finish["checkpoint"] == "complete"
    assert finish["write_baseline"] is True
    assert wire.result.complete is True
    assert wire.result.items_seen == 2


def test_a_resumed_page_that_replays_the_saved_fingerprint_stalls_before_bronze() -> None:
    ids = ("A", "B")
    journal = FakeJournal()
    journal.states[(WALK.venue, WALK.endpoint, WALK.canonical_query)] = CheckpointState(
        cursor="c1",
        last_fingerprint=page_fingerprint_of(WALK, ids),
        pages=2,
        completed_at_ms=None,
    )
    wire = run(lambda cursor: [page(ids, cursor=cursor, next_cursor="c2")], journal=journal)

    assert [item.ids for item in wire.yielded] == [ids]
    assert wire.writer.frames == []
    assert wire.journal.saves == []
    finish = wire.journal.finishes[0]
    assert finish["status"] == "DEGRADED"
    assert finish["degraded_reason"] == "duplicate_page_ids"
    assert finish["checkpoint"] == "reset"
    assert finish["write_baseline"] is False
    assert finish["pages"] == 2
    assert wire.result.complete is False
    assert wire.result.degraded_reason == "duplicate_page_ids"
    state = wire.journal.state(WALK)
    assert state is not None
    assert state.completed_at_ms == TS_RECV_MS
    assert state.cursor is None


def test_a_resumed_page_with_a_new_fingerprint_is_written_normally() -> None:
    journal = FakeJournal()
    journal.states[(WALK.venue, WALK.endpoint, WALK.canonical_query)] = CheckpointState(
        cursor="c1",
        last_fingerprint=page_fingerprint_of(WALK, ("A", "B")),
        pages=2,
        completed_at_ms=None,
    )
    wire = run(
        lambda cursor: [page(("C", "D"), cursor=cursor, terminal=done())],
        journal=journal,
    )

    assert len(wire.writer.frames) == 1
    assert wire.result.complete is True
    assert wire.result.items_seen == 2
    assert wire.journal.finishes[0]["write_baseline"] is False


def test_claim_run_stamp_returns_the_first_observed_at_ms_when_it_is_free() -> None:
    assert claim_run_stamp(1_000, lambda stamp: True) == 1_000


def test_claim_run_stamp_advances_past_taken_milliseconds() -> None:
    taken: set[int] = {1_000, 1_001}
    attempts: list[int] = []

    def append(stamp: int) -> bool:
        attempts.append(stamp)
        if stamp in taken:
            return False
        taken.add(stamp)
        return True

    assert claim_run_stamp(1_000, append) == 1_002
    assert attempts == [1_000, 1_001, 1_002]


def test_claim_run_stamp_raises_after_the_bounded_attempts() -> None:
    attempts: list[int] = []

    def append(stamp: int) -> bool:
        attempts.append(stamp)
        return False

    with pytest.raises(RuntimeError, match="no free observed_at_ms"):
        claim_run_stamp(1_000, append)
    assert len(attempts) == MAX_RUN_STAMP_ATTEMPTS == 1000
    assert attempts[-1] == 1_999
