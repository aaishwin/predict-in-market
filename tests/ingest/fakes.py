import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from pme.bronze.segment import RawFrame
from pme.contracts.enums import PipelineMode
from pme.ingest.checkpoint import CheckpointAction, CheckpointState
from pme.ingest.poller import Walk
from pme.platform.pagination import CursorStalled, Done, ExhaustedReason, PaginationState

Key = tuple[str, str, str]


def key_of(walk: Walk) -> Key:
    return (walk.venue, walk.endpoint, walk.canonical_query)


@dataclass
class FakeJournal:
    states: dict[Key, CheckpointState] = field(default_factory=dict)
    saves: list[dict[str, Any]] = field(default_factory=list)
    finishes: list[dict[str, Any]] = field(default_factory=list)
    loads: list[Walk] = field(default_factory=list)

    def state(self, walk: Walk) -> CheckpointState | None:
        return self.states.get(key_of(walk))

    def load(self, walk: Walk) -> CheckpointState | None:
        self.loads.append(walk)
        return self.states.get(key_of(walk))

    def save_page(
        self,
        walk: Walk,
        *,
        cursor: str | None,
        last_fingerprint: str | None,
        pages: int,
        updated_at_ms: int,
    ) -> None:
        self.saves.append(
            {
                "walk": walk,
                "cursor": cursor,
                "last_fingerprint": last_fingerprint,
                "pages": pages,
                "updated_at_ms": updated_at_ms,
            }
        )
        self.states[key_of(walk)] = CheckpointState(
            cursor=cursor,
            last_fingerprint=last_fingerprint,
            pages=pages,
            completed_at_ms=None,
        )

    def finish(
        self,
        walk: Walk,
        *,
        status: str,
        items_seen: int,
        observed_at_ms: int,
        mode: PipelineMode,
        degraded_reason: str | None,
        checkpoint: CheckpointAction,
        write_baseline: bool,
        pages: int | None = None,
    ) -> None:
        self.finishes.append(
            {
                "walk": walk,
                "status": status,
                "items_seen": items_seen,
                "observed_at_ms": observed_at_ms,
                "mode": mode,
                "degraded_reason": degraded_reason,
                "checkpoint": checkpoint,
                "write_baseline": write_baseline,
                "pages": pages,
            }
        )
        previous = self.states.get(key_of(walk))
        if checkpoint == "keep":
            return
        self.states[key_of(walk)] = CheckpointState(
            cursor=None,
            last_fingerprint=previous.last_fingerprint if previous is not None else None,
            pages=pages if pages is not None else (previous.pages if previous else 0),
            completed_at_ms=observed_at_ms,
        )


class RecordingWriter:
    def __init__(self) -> None:
        self.frames: list[RawFrame] = []

    def write_batch(self, frames: Sequence[RawFrame]) -> list[RawFrame]:
        self.frames.extend(frames)
        return list(frames)


@dataclass(frozen=True)
class FakeSegment:
    object_key: str


class SegmentWriter:
    # BronzeWriter returns one Segment per frame; a duplicate raw_segment insert is still a
    # persisted page, so a non-empty result is success.
    def __init__(self) -> None:
        self.frames: list[RawFrame] = []
        self.segments: list[FakeSegment] = []

    def write_batch(self, frames: Sequence[RawFrame]) -> list[FakeSegment]:
        self.frames.extend(frames)
        written = [FakeSegment(object_key=str(index)) for index, _ in enumerate(frames)]
        self.segments.extend(written)
        return written


class FailingWriter:
    # Mirrors BronzeWriter.write_batch returning []: the put, the staging or the raw_segment
    # insert failed and nothing reached raw_segment.
    def __init__(self, succeed_before: int = 0) -> None:
        self.frames: list[RawFrame] = []
        self.succeed_before = succeed_before
        self.calls = 0

    def write_batch(self, frames: Sequence[RawFrame]) -> list[RawFrame]:
        self.calls += 1
        self.frames.extend(frames)
        return list(frames) if self.calls <= self.succeed_before else []


@dataclass(frozen=True)
class FakeResponse:
    raw: bytes
    status: int


@dataclass(frozen=True)
class FakePage:
    ids: tuple[str, ...]
    response: FakeResponse
    cursor: str | None = None
    next_cursor: str | None = None
    terminal: object = None


STATE = PaginationState(endpoint="/markets", canonical_query="limit=100")


def done() -> Done:
    return Done(state=STATE, exhausted_reason=ExhaustedReason.CURSOR_EMPTY)


def stalled() -> CursorStalled:
    return CursorStalled(state=STATE, cursor="c1", fingerprint="0" * 64, reason="no_new_ids")


@dataclass(frozen=True)
class FakeRefusal:
    status: int
    reason: str


def page(
    ids: Sequence[str],
    *,
    raw: bytes | None = None,
    cursor: str | None = None,
    next_cursor: str | None = None,
    terminal: object = None,
    status: int = 200,
) -> FakePage:
    body = raw if raw is not None else json.dumps({"ids": list(ids)}).encode("utf-8")
    return FakePage(
        ids=tuple(ids),
        response=FakeResponse(raw=body, status=status),
        cursor=cursor,
        next_cursor=next_cursor,
        terminal=terminal,
    )
