import asyncio
import logging
import threading
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol, runtime_checkable

from pme.bronze.segment import RawFrame
from pme.contracts.enums import PipelineMode
from pme.ingest.checkpoint import CheckpointAction, WalkJournal
from pme.platform.clock import Clock
from pme.platform.pagination import CursorStalled, Done, page_fingerprint

__all__ = [
    "BRONZE_WRITE_FAILED",
    "STALLED_REASON",
    "FrameWriter",
    "Page",
    "PageRefusal",
    "PageResponse",
    "PagesFactory",
    "RecordingWriter",
    "TerminalKind",
    "Termination",
    "Walk",
    "WalkResult",
    "degraded_walk",
    "finish_walk",
    "page_fingerprint_of",
    "pause",
    "raw_frame",
    "run_walk",
    "stop_requested",
    "termination",
]

_log = logging.getLogger(__name__)

STALLED_REASON = "duplicate_page_ids"
BRONZE_WRITE_FAILED = "bronze_write_failed"


@dataclass(frozen=True)
class Walk:
    venue: str
    endpoint: str
    canonical_query: str
    channel: str
    route: str
    check_name: str
    partition_key: str


@dataclass(frozen=True)
class WalkResult:
    check_name: str
    status: str
    items_seen: int
    pages: int
    degraded_reason: str | None
    complete: bool
    ids: tuple[str, ...]
    resumed: bool = False


class PageResponse(Protocol):
    @property
    def raw(self) -> bytes: ...

    @property
    def status(self) -> int: ...


@runtime_checkable
class PageRefusal(Protocol):
    @property
    def status(self) -> int: ...

    @property
    def reason(self) -> str: ...


class Page(Protocol):
    @property
    def ids(self) -> tuple[str, ...]: ...

    @property
    def response(self) -> PageResponse: ...

    @property
    def cursor(self) -> str | None: ...

    @property
    def next_cursor(self) -> str | None: ...

    @property
    def terminal(self) -> object: ...


PagesFactory = Callable[[str | None], AsyncIterator[Page]]


class FrameWriter(Protocol):
    # BronzeWriter returns the persisted Segments: [] when the object store put, the staging
    # or the raw_segment insert failed, and one Segment per frame otherwise.
    def write_batch(self, frames: Sequence[RawFrame]) -> Sequence[object]: ...


class RecordingWriter:
    """Delegates write_batch to the real writer and records the frames it persisted."""

    def __init__(self, inner: FrameWriter, frames: list[RawFrame]) -> None:
        self.inner = inner
        self.frames = frames

    def write_batch(self, frames: Sequence[RawFrame]) -> Sequence[object]:
        written = self.inner.write_batch(frames)
        # BronzeWriter returns [] when the put, the staging or the raw_segment insert failed,
        # so only a non-empty result means the frames reached bronze.
        if written:
            self.frames.extend(frames)
        return written


class TerminalKind(StrEnum):
    CONTINUE = "continue"
    DONE = "done"
    STALLED = "stalled"
    REFUSED = "refused"


@dataclass(frozen=True)
class Termination:
    kind: TerminalKind
    status: int | None = None


def termination(terminal: object) -> Termination:
    if terminal is None:
        return Termination(TerminalKind.CONTINUE)
    if isinstance(terminal, Done):
        return Termination(TerminalKind.DONE)
    if isinstance(terminal, CursorStalled):
        return Termination(TerminalKind.STALLED)
    if isinstance(terminal, PageRefusal):
        return Termination(TerminalKind.REFUSED, terminal.status)
    raise TypeError(f"a page ended with {type(terminal).__name__}, which is no known terminal")


def stop_requested(should_stop: Callable[[], bool] | None) -> bool:
    return should_stop is not None and should_stop()


def raw_frame(walk: Walk, raw: bytes, *, ts_recv_ms: int) -> RawFrame:
    return RawFrame(
        market_id=f"{walk.venue}:{walk.route}",
        ts_recv_ms=ts_recv_ms,
        ts_exchange_ms=None,
        conn_epoch=0,
        seq=None,
        clock_value="",
        payload=raw,
    )


def page_fingerprint_of(walk: Walk, ids: tuple[str, ...]) -> str:
    return page_fingerprint(
        walk.endpoint,
        walk.canonical_query,
        ids[0] if ids else None,
        ids[-1] if ids else None,
        len(ids),
    )


def finish_walk(
    journal: WalkJournal,
    walk: Walk,
    result: WalkResult,
    *,
    observed_at_ms: int,
    mode: PipelineMode,
    checkpoint: CheckpointAction,
    write_baseline: bool,
    pages: int | None = None,
) -> WalkResult:
    journal.finish(
        walk,
        status=result.status,
        items_seen=result.items_seen,
        observed_at_ms=observed_at_ms,
        mode=mode,
        degraded_reason=result.degraded_reason,
        checkpoint=checkpoint,
        write_baseline=write_baseline,
        pages=pages,
    )
    return result


def degraded_walk(
    journal: WalkJournal,
    walk: Walk,
    *,
    reason: str,
    items_seen: int,
    pages: int,
    ids: tuple[str, ...],
    observed_at_ms: int,
    mode: PipelineMode,
    checkpoint: CheckpointAction,
    resumed: bool = False,
) -> WalkResult:
    return finish_walk(
        journal,
        walk,
        WalkResult(
            check_name=walk.check_name,
            status="DEGRADED",
            items_seen=items_seen,
            pages=pages,
            degraded_reason=reason,
            complete=False,
            ids=ids,
            resumed=resumed,
        ),
        observed_at_ms=observed_at_ms,
        mode=mode,
        checkpoint=checkpoint,
        write_baseline=False,
        pages=pages,
    )


async def run_walk(
    *,
    walk: Walk,
    pages: PagesFactory,
    writer: FrameWriter,
    journal: WalkJournal,
    clock: Clock,
    mode: PipelineMode = PipelineMode.LIVE,
    should_stop: Callable[[], bool] | None = None,
) -> WalkResult:
    checkpoint = journal.load(walk)
    resume = checkpoint if checkpoint is not None and checkpoint.completed_at_ms is None else None
    # Only a walk that began at page 1 refreshes the baseline: a resumed walk holds no
    # prior-run ids, so its items_seen is a mid-catalogue count, not a catalogue size.
    baseline_allowed = resume is None
    cursor = resume.cursor if resume is not None else None
    page_count = resume.pages if resume is not None else 0
    seen: dict[str, None] = {}
    first_page = True

    async for page in pages(cursor):
        now_ms = int(clock.now_s() * 1000)
        ended = termination(page.terminal)
        if ended.kind is TerminalKind.STALLED:
            _log.warning(
                "ingest.walk.stalled",
                extra={"check_name": walk.check_name, "pages": page_count},
            )
            return degraded_walk(
                journal,
                walk,
                reason=STALLED_REASON,
                items_seen=len(seen),
                pages=page_count,
                ids=tuple(seen),
                observed_at_ms=now_ms,
                mode=mode,
                checkpoint="reset",
                resumed=resume is not None,
            )
        if ended.kind is TerminalKind.REFUSED:
            _log.warning(
                "ingest.walk.refused",
                extra={
                    "check_name": walk.check_name,
                    "status": ended.status,
                    "pages": page_count,
                },
            )
            return degraded_walk(
                journal,
                walk,
                reason=f"http_{ended.status}",
                items_seen=len(seen),
                pages=page_count,
                ids=tuple(seen),
                observed_at_ms=now_ms,
                mode=mode,
                checkpoint="reset",
                resumed=resume is not None,
            )
        # A venue that ignores the saved cursor replays the page whose fingerprint was
        # stored, and that page is already in bronze: stall before writing it again.
        replayed = (
            first_page
            and resume is not None
            and resume.last_fingerprint is not None
            and bool(page.ids)
            and page_fingerprint_of(walk, page.ids) == resume.last_fingerprint
        )
        first_page = False
        if replayed:
            _log.warning(
                "ingest.walk.replayed",
                extra={"check_name": walk.check_name, "pages": page_count},
            )
            return degraded_walk(
                journal,
                walk,
                reason=STALLED_REASON,
                items_seen=len(seen),
                pages=page_count,
                ids=tuple(seen),
                observed_at_ms=now_ms,
                mode=mode,
                checkpoint="reset",
                resumed=resume is not None,
            )
        written = writer.write_batch([raw_frame(walk, page.response.raw, ts_recv_ms=now_ms)])
        if not written:
            _log.warning(
                "ingest.walk.bronze_write_failed",
                extra={"check_name": walk.check_name, "pages": page_count},
            )
            return degraded_walk(
                journal,
                walk,
                reason=BRONZE_WRITE_FAILED,
                items_seen=len(seen),
                pages=page_count,
                ids=tuple(seen),
                observed_at_ms=now_ms,
                mode=mode,
                checkpoint="keep",
                resumed=resume is not None,
            )
        seen.update(dict.fromkeys(page.ids))
        page_count += 1
        if ended.kind is TerminalKind.DONE:
            _log.info(
                "ingest.walk.complete",
                extra={
                    "check_name": walk.check_name,
                    "items_seen": len(seen),
                    "pages": page_count,
                },
            )
            return finish_walk(
                journal,
                walk,
                WalkResult(
                    check_name=walk.check_name,
                    status="OK",
                    items_seen=len(seen),
                    pages=page_count,
                    degraded_reason=None,
                    complete=True,
                    ids=tuple(seen),
                    resumed=resume is not None,
                ),
                observed_at_ms=now_ms,
                mode=mode,
                checkpoint="complete",
                write_baseline=baseline_allowed and bool(seen),
                pages=page_count,
            )
        journal.save_page(
            walk,
            cursor=page.next_cursor,
            last_fingerprint=page_fingerprint_of(walk, page.ids),
            pages=page_count,
            updated_at_ms=now_ms,
        )
        if stop_requested(should_stop):
            return finish_walk(
                journal,
                walk,
                WalkResult(
                    check_name=walk.check_name,
                    status="STOPPED",
                    items_seen=len(seen),
                    pages=page_count,
                    degraded_reason=None,
                    complete=False,
                    ids=tuple(seen),
                    resumed=resume is not None,
                ),
                observed_at_ms=now_ms,
                mode=mode,
                checkpoint="keep",
                write_baseline=False,
                pages=page_count,
            )
    raise RuntimeError(f"{walk.check_name}: the page iterator ended without a terminal page")


async def pause(
    interval_s: float, *, stop: threading.Event, clock: Clock, step_s: float = 1.0
) -> None:
    deadline = clock.monotonic_s() + interval_s
    while not stop.is_set():
        remaining = deadline - clock.monotonic_s()
        if remaining <= 0:
            return
        await asyncio.sleep(min(remaining, step_s))
