"""Adversarial acceptance tests for the Bronze writer (plan tasks 21-22).

This file was written by an independent tester from the plan text, not from the
implementation. Every case names the failure mode it hunts, and each one is built so that a
*plausible wrong implementation* fails it:

* a writer that verifies nothing after `put` (case 1),
* a writer that trusts the byte count but not the bytes (case 2),
* a writer whose durability boundary is the `append`, not the flush (cases 3-4),
* a writer that derives rotation from the wall clock (case 5),
* a writer that partitions on `ts_exchange_ms` or forgets the plausibility window (cases 6-7),
* a writer that refuses at the buffer bound instead of above it (case 8),
* a writer whose eviction order is whatever `iterdir` returns (case 9),
* a writer that reports a duplicate insert as an error (case 10),
* a writer that lets one key describe two partitions (case 11),
* a writer that runs a second drain concurrently (case 12).

The seams are the ones production injects: `ObjectStore`, the `SegmentInserter` callable and
`Clock`. No Docker, no PostgreSQL and no S3 are needed or available, so S3 behaviour itself
is unprovable here and is stated as such in the report.

Three cases here were filed as open defects against an earlier build (a dead drainer losing
the buffer uncounted, an unrecoverable staging failure counted `error`, and one segment
counted in two counters), followed by two more (a durable segment counted `dropped`, and an
orphan Parquet left behind by a partial spill rename). All five are fixed; every such case now
guards a defect that was fixed and must not return, and each one's docstring names the counter
semantics or queue invariant it locks down.
"""

from __future__ import annotations

import functools
import hashlib
import io
import json
import os
import signal
import stat
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import polars as pl
import pytest
from prometheus_client import REGISTRY

from pme.bronze.layout import dt_hour, object_key, parse_key
from pme.bronze.segment import RawFrame, Segment, sidecar_json
from pme.bronze.writer import BronzeWriter, ObjectStoreError, rehash_object
from pme.platform.clock import FakeClock
from pme.platform.retry import RetryPolicy
from pme.platform.settings import Settings
from pme.store.raw_segment import MissingPartitionError

VENUE = "kalshi"
CHANNEL = "orderbook_delta"
PREFIX = "bronze"

# 2023-11-14T22:13:20Z. Every expectation is stated relative to it, so no case reads a clock
# to decide what it expects.
BASE_MS = 1_700_000_000_000
DAY_MS = 86_400_000
MIDNIGHT_MS = (BASE_MS // DAY_MS) * DAY_MS + DAY_MS

REPO_ROOT = Path(__file__).resolve().parents[2]


def frame(
    ts_recv_ms: int = BASE_MS,
    *,
    market_id: str = "m1",
    conn_epoch: int = 1,
    seq: int = 1,
    payload: bytes = b'{"a":1}',
) -> RawFrame:
    return RawFrame(
        market_id=market_id,
        ts_recv_ms=ts_recv_ms,
        ts_exchange_ms=None,
        conn_epoch=conn_epoch,
        seq=seq,
        clock_value="c",
        payload=payload,
    )


def batch(count: int, *, prefix: str = "m", base_ms: int = BASE_MS) -> list[RawFrame]:
    return [
        frame(base_ms + index, market_id=f"{prefix}{index}", seq=index, payload=b'{"i":%d}' % index)
        for index in range(count)
    ]


# ---------------------------------------------------------------------------- fakes


class FakeStore:
    """An in-memory `ObjectStore` with a stall switch and observable put attempts."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.puts: list[str] = []
        self.delay_s = 0.0
        self.in_put = threading.Event()

    def put(self, key: str, path: Path) -> None:
        self.puts.append(key)
        self.in_put.set()
        if self.delay_s:
            time.sleep(self.delay_s)
        self.objects[key] = path.read_bytes()

    def head(self, key: str) -> int | None:
        blob = self.objects.get(key)
        return None if blob is None else len(blob)

    def get(self, key: str) -> bytes:
        return self.objects[key]


class TruncatingStore(FakeStore):
    """Accepts the put, then reports a smaller size from `head`: a truncated upload.

    Real object stores do this after a partial multipart upload or a proxy that cuts the
    body: the client is told 200 and the object is short. Nothing in the client can tell
    the difference except `head`, which is exactly the check under test.
    """

    def __init__(self, truncate_puts: int) -> None:
        super().__init__()
        self.remaining_bad_head = truncate_puts

    def head(self, key: str) -> int | None:
        size = super().head(key)
        if size is None or self.remaining_bad_head <= 0:
            return size
        self.remaining_bad_head -= 1
        return size - 1

    def heal(self) -> None:
        self.remaining_bad_head = 0


class CorruptingStore(FakeStore):
    """Returns the object's bytes with one flipped bit, at the same length."""

    def get(self, key: str) -> bytes:
        blob = bytearray(self.objects[key])
        blob[len(blob) // 2] ^= 0xFF
        return bytes(blob)


class FakeInserter:
    """Records segments; a repeated `(venue, channel, sha256, dt)` is a duplicate."""

    def __init__(self) -> None:
        self.segments: list[Segment] = []
        self.calls = 0
        self.fail_with: BaseException | None = None
        self.duplicate: bool = False
        self._keys: set[tuple[str, str, str, date]] = set()

    def __call__(self, segment: Segment) -> bool:
        self.calls += 1
        if self.fail_with is not None:
            raise self.fail_with
        if self.duplicate:
            return False
        key = (segment.venue, segment.channel, segment.sha256, segment.dt)
        if key in self._keys:
            return False
        self._keys.add(key)
        self.segments.append(segment)
        return True

    @property
    def rows(self) -> int:
        return sum(segment.row_count for segment in self.segments)


@dataclass
class SteppingClock:
    """`monotonic_s` only ever advances; `now_s` may be stepped anywhere, including back."""

    now: float
    monotonic: float = 0.0

    def now_s(self) -> float:
        return self.now

    def monotonic_s(self) -> float:
        return self.monotonic

    def advance(self, seconds: float) -> None:
        self.monotonic += seconds
        self.now += seconds

    def step_wall(self, seconds: float) -> None:
        """A wall-clock correction. Negative is a step backwards, which is the case under test."""
        self.now += seconds


def _settings(spill_dir: Path, **overrides: object) -> Settings:
    values: dict[str, object] = {
        "s3_prefix": PREFIX,
        "bronze_spill_dir": spill_dir,
        "bronze_rotate_bytes": 1 << 20,
        "bronze_rotate_seconds": 300.0,
        "bronze_buffer_bytes": 1 << 20,
        "spill_buffer_bytes": 1 << 30,
    }
    values.update(overrides)
    return Settings().model_copy(update=values)  # type: ignore[call-arg]


@dataclass
class Harness:
    writer: BronzeWriter
    store: FakeStore
    insert: FakeInserter
    settings: Settings
    clock: object = field(default=None)

    @property
    def spill(self) -> Path:
        return self.settings.bronze_spill_dir

    @property
    def pending(self) -> Path:
        return self.spill / "pending"

    @property
    def staging(self) -> Path:
        return self.spill / "staging"


@pytest.fixture
def build(tmp_path: Path) -> Iterator[Callable[..., Harness]]:
    """A writer wired to fakes, closed at teardown so no thread outlives the case."""
    created: list[BronzeWriter] = []

    def factory(
        *,
        store: FakeStore | None = None,
        clock: object | None = None,
        retry_attempts: int = 1,
        **overrides: object,
    ) -> Harness:
        spill_dir = Path(str(overrides.pop("bronze_spill_dir", tmp_path / "spill")))
        settings = _settings(spill_dir, **overrides)
        real_store = store if store is not None else FakeStore()
        insert = FakeInserter()
        real_clock = clock if clock is not None else FakeClock(now=BASE_MS / 1000.0)
        writer = BronzeWriter(
            venue=VENUE,
            channel=CHANNEL,
            settings=settings,
            store=real_store,
            insert=insert,
            clock=real_clock,  # type: ignore[arg-type]
            # A retry schedule of real seconds would make the suite slow and jittered; the
            # policy's own arithmetic is tested in `tests/platform/test_retry.py`.
            retry=RetryPolicy(max_attempts=retry_attempts, base_delay_s=0.001, max_delay_s=0.002),
        )
        created.append(writer)
        return Harness(
            writer=writer, store=real_store, insert=insert, settings=settings, clock=real_clock
        )

    yield factory
    for writer in created:
        writer.close(timeout_s=20.0)


def _sample(name: str, labels: dict[str, str]) -> float:
    value = REGISTRY.get_sample_value(name, labels)
    return 0.0 if value is None else value


def _outcome(outcome: str) -> float:
    return _sample("bronze_writes_total", {"outcome": outcome})


def _wait_until(predicate: Callable[[], bool], timeout_s: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def _frames_in(blob: bytes) -> pl.DataFrame:
    return pl.read_parquet(io.BytesIO(blob))


def _assert_key_agrees_with_its_frames(segment: Segment, blob: bytes) -> None:
    """The oracle for every `dt=`/`hour=`/`epoch=` claim: `parse_key` plus the file's rows.

    A replay reads the rows out of the object and decides which day, hour and epoch they
    belong to. If the key's prefix disagrees with any row, the file is in the wrong partition
    and a window query either misses it or reads a row it never captured.
    """
    parsed = parse_key(segment.object_key, prefix=PREFIX)
    assert (parsed.dt, parsed.hour, parsed.epoch) == (segment.dt, segment.hour, segment.epoch)
    rows = _frames_in(blob)
    assert rows.height == segment.row_count
    for ts_recv_ms, conn_epoch in zip(
        rows["ts_recv_ms"].to_list(), rows["conn_epoch"].to_list(), strict=True
    ):
        assert dt_hour(ts_recv_ms) == (parsed.dt, parsed.hour)
        assert conn_epoch == parsed.epoch


# ------------------------------------------------------- 1. a truncated upload leaves no row


def test_a_truncated_upload_retries_then_spills_and_never_inserts_a_row(
    build: Callable[..., Harness],
) -> None:
    """`head` smaller than `byte_size` is a failed upload: retried per policy, then spilled.

    Failure mode caught: a writer that trusts `put` returning without raising. The object is
    short, the row would point at a file that cannot be replayed, and the frames would be
    counted `ok`. The retry count is asserted against `RetryPolicy.max_attempts` because a
    single attempt is a different (weaker) durability claim than the plan's "blocks and
    retries".
    """
    store = TruncatingStore(truncate_puts=99)
    harness = build(store=store, retry_attempts=3)
    before_ok, before_error = _outcome("ok"), _outcome("error")

    assert harness.writer.write_batch(batch(2)) == []

    assert len(store.puts) == 3, f"expected 3 attempts, saw {len(store.puts)}"
    assert _outcome("ok") == before_ok
    assert _outcome("error") == before_error + 2
    # No row for a segment whose object is short, and the segment is queued for retry rather
    # than dropped.
    assert harness.insert.calls == 0
    assert harness.insert.segments == []
    assert len(list(harness.pending.glob("*.parquet"))) == 1
    assert len(list(harness.pending.glob("*.json"))) == 1


def test_a_truncated_upload_becomes_a_row_once_head_agrees(
    build: Callable[..., Harness],
) -> None:
    """The spilled segment is retried by the drainer, and only then is a row written.

    Failure mode caught: a spill that is written and never read again, so a recovered store
    leaves the capture permanently one segment behind while every counter says `error`.
    """
    store = TruncatingStore(truncate_puts=99)
    harness = build(store=store)
    assert harness.writer.write_batch(batch(2)) == []
    assert harness.insert.calls == 0

    store.heal()
    before_ok = _outcome("ok")
    assert harness.writer.flush() is True

    assert harness.insert.calls == 1
    assert harness.insert.rows == 2
    assert list(harness.pending.iterdir()) == []
    assert _outcome("ok") == before_ok + 2
    segment = harness.insert.segments[0]
    assert store.head(segment.object_key) == segment.byte_size


# ------------------------------------- 2. a corrupted body fails the round-trip rehash


def test_rehash_detects_same_size_corruption_the_head_size_check_cannot(
    build: Callable[..., Harness],
) -> None:
    """A body mutated in place keeps its length, so only the rehash can see it.

    Failure mode caught: verifying an upload with a byte count and calling it a digest
    proof. `head` is the cheap always-on check (Decision 9) and it is blind to this; the
    round-trip rehash is the only thing that catches a backend that returns different bytes
    of the same length, and that is the failure Remaining-2 says the rehash exists for.
    """
    harness = build()
    segment = harness.writer.write_batch(batch(2))[0]
    sent = harness.store.objects[segment.object_key]

    corrupting = CorruptingStore()
    corrupting.objects = dict(harness.store.objects)
    received = corrupting.get(segment.object_key)

    assert len(received) == len(sent) == segment.byte_size
    assert corrupting.head(segment.object_key) == segment.byte_size, (
        "the size check passes on corruption, so it cannot be the proof"
    )
    assert rehash_object(corrupting, segment.object_key) != segment.sha256
    # And the honest store still round-trips, so the probe is not simply always-unequal.
    assert rehash_object(harness.store, segment.object_key) == segment.sha256


def test_the_writer_verifies_the_size_and_not_merely_the_put_return(
    build: Callable[..., Harness],
) -> None:
    """The verification the writer actually runs on the hot path is `head == byte_size`.

    Failure mode caught: a writer that skips `head` because `put` did not raise. A store that
    loses the object entirely (`head` reports `None`) must fail the attempt the same way a
    short object does, not record a row pointing at nothing.
    """

    class VanishingStore(FakeStore):
        def head(self, key: str) -> int | None:
            return None

    harness = build(store=VanishingStore(), retry_attempts=2)
    before_error = _outcome("error")

    assert harness.writer.write_batch(batch(1)) == []

    assert harness.insert.calls == 0
    assert _outcome("error") == before_error + 1
    assert len(list(harness.pending.glob("*.parquet"))) == 1


# ------------------------------------ 3-4. SIGKILL durability, in a real child process

CHILD_SOURCE = r'''
"""A capture process that appends frames, optionally flushes, and then dies by SIGKILL."""

import json
import os
import signal
import sys
from pathlib import Path
from typing import Any

from prometheus_client import REGISTRY

from pme.bronze.segment import RawFrame
from pme.bronze.writer import BronzeWriter
from pme.platform.clock import FakeClock
from pme.platform.retry import RetryPolicy
from pme.platform.settings import Settings


class FileStore:
    """A directory standing in for the object store, fsynced on every put."""

    def __init__(self, root: str) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        return self.root / key.replace("/", "__")

    def put(self, key: str, path: Path) -> None:
        blob = path.read_bytes()
        with self._path(key).open("wb") as handle:
            handle.write(blob)
            handle.flush()
            os.fsync(handle.fileno())

    def head(self, key: str) -> int | None:
        path = self._path(key)
        return path.stat().st_size if path.exists() else None

    def get(self, key: str) -> bytes:
        return self._path(key).read_bytes()


class FileInserter:
    """A file standing in for the `raw_segment` row, appended line by line and fsynced."""

    def __init__(self, path: str) -> None:
        self.path = Path(path)

    def __call__(self, segment: Any) -> bool:
        with self.path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"sha256": segment.sha256, "rows": segment.row_count,
                                     "object_key": segment.object_key}) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        return True


def main() -> None:
    config = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    store_dir = config["store_dir"]
    rows_path = config["rows_path"]
    state_path = config["state_path"]
    base_ms = config["base_ms"]
    first = config["first"]
    second = config["second"]

    settings = Settings().model_copy(  # type: ignore[call-arg]
        update={
            "s3_prefix": "bronze",
            "bronze_spill_dir": Path(config["spill_dir"]),
            # Rotation is frozen by the clock, so nothing drains except an explicit flush.
            "bronze_rotate_seconds": 3600.0,
            "bronze_rotate_bytes": 1 << 30,
            "bronze_buffer_bytes": 1 << 30,
            "spill_buffer_bytes": 1 << 30,
        }
    )
    writer = BronzeWriter(
        venue="kalshi",
        channel="orderbook_delta",
        settings=settings,
        store=FileStore(store_dir),
        insert=FileInserter(rows_path),
        clock=FakeClock(now=base_ms / 1000.0, monotonic=0.0),
        retry=RetryPolicy(max_attempts=2, base_delay_s=0.001, max_delay_s=0.002),
    )

    def append_range(start: int, count: int) -> int:
        accepted = 0
        for index in range(start, start + count):
            item = RawFrame(
                market_id=f"m{index}",
                ts_recv_ms=base_ms + index,
                ts_exchange_ms=None,
                conn_epoch=1,
                seq=index,
                clock_value="c",
                payload=b"{\"i\":%d}" % index,
            )
            accepted += 1 if writer.append(item) else 0
        return accepted

    appended = append_range(0, first)
    if config["mode"] == "after_flush":
        assert writer.flush(timeout_s=30.0) is True
    else:
        assert writer.flush(timeout_s=30.0) is True
        appended += append_range(first, second)

    def counter(name: str, labels: dict) -> float:
        value = REGISTRY.get_sample_value(name, labels)
        return 0.0 if value is None else value

    state = {
        "mode": config["mode"],
        "appended": appended,
        "depth_at_kill": counter("bronze_buffer_depth", {}),
        "dropped_at_kill": counter("bronze_writes_total", {"outcome": "dropped"}),
        "error_at_kill": counter("bronze_writes_total", {"outcome": "error"}),
        "ok_at_kill": counter("bronze_writes_total", {"outcome": "ok"}),
    }
    # Flushed and fsynced *before* the kill, or the parent would be reading a torn file and
    # calling that evidence.
    with Path(state_path).open("w", encoding="utf-8") as handle:
        json.dump(state, handle)
        handle.flush()
        os.fsync(handle.fileno())

    os.kill(os.getpid(), signal.SIGKILL)


main()
'''


@dataclass
class KillResult:
    returncode: int
    state: dict[str, float]
    persisted_market_ids: list[str]
    persisted_rows: int
    recorded_rows: int
    recorded_segments: int
    config: dict[str, object]


def _run_child(tmp_path: Path, *, mode: str, first: int, second: int) -> KillResult:
    """Run the capture child, SIGKILL it, and report what survived on disk."""
    script = tmp_path / "capture_child.py"
    script.write_text(CHILD_SOURCE, encoding="utf-8")
    store_dir = tmp_path / f"store-{mode}"
    rows_path = tmp_path / f"rows-{mode}.jsonl"
    state_path = tmp_path / f"state-{mode}.json"
    config = {
        "mode": mode,
        "store_dir": str(store_dir),
        "rows_path": str(rows_path),
        "state_path": str(state_path),
        "spill_dir": str(tmp_path / f"spill-{mode}"),
        "base_ms": BASE_MS,
        "first": first,
        "second": second,
    }
    config_path = tmp_path / f"config-{mode}.json"
    config_path.write_text(json.dumps(config), encoding="utf-8")

    completed = subprocess.run(
        [sys.executable, str(script), str(config_path)],
        cwd=str(REPO_ROOT),
        env=dict(os.environ),
        capture_output=True,
        timeout=120,
        check=False,
    )

    persisted_ids: list[str] = []
    persisted_rows = 0
    if store_dir.exists():
        for path in sorted(store_dir.iterdir()):
            rows = pl.read_parquet(path)
            persisted_ids.extend(rows["market_id"].to_list())
            persisted_rows += rows.height
    recorded_lines = (
        [line for line in rows_path.read_text(encoding="utf-8").splitlines() if line]
        if rows_path.exists()
        else []
    )
    state = json.loads(state_path.read_text(encoding="utf-8")) if state_path.exists() else {}
    return KillResult(
        returncode=completed.returncode,
        state=state,
        persisted_market_ids=persisted_ids,
        persisted_rows=persisted_rows,
        recorded_rows=sum(json.loads(line)["rows"] for line in recorded_lines),
        recorded_segments=len(recorded_lines),
        config=config,
    )


def test_sigkill_after_flush_loses_zero_frames(tmp_path: Path) -> None:
    """The acceptance: `flush()` is the durability boundary, so a kill after it loses nothing.

    Failure mode caught: a writer that returns from `flush()` before the object and the row
    are on disk — a buffered writer, an un-awaited upload, or a `flush` that only wakes the
    drainer thread. A real SIGKILL, not `os._exit`, because an exit handler would repair
    exactly the state this case is measuring.

    `shortcut:` the child is killed between flushes, so a kill *inside* an in-flight upload
    (where the object is written but the row is not) is not covered by this case.
    """
    result = _run_child(tmp_path, mode="after_flush", first=8, second=0)

    assert result.returncode == -signal.SIGKILL, (
        f"child exited {result.returncode}, stderr was not a SIGKILL: {result.returncode}"
    )
    assert result.state["appended"] == 8
    assert result.persisted_rows == 8, f"survived {result.persisted_rows} of 8 frames"
    assert result.recorded_rows == 8
    assert result.recorded_segments == 1
    assert sorted(result.persisted_market_ids) == sorted(f"m{i}" for i in range(8))


def test_sigkill_before_flush_loses_at_most_the_buffer_depth(tmp_path: Path) -> None:
    """A kill before the flush may lose the open window, and the loss is accounted for.

    Failure mode caught: silent loss. The plan's claim is `appended - persisted <= dropped +
    depth at kill`, so nothing may vanish without appearing in a counter, and nothing may be
    both counted as lost and present in the store. A writer that drops the buffer without
    counting it fails the inequality; a writer that counts a persisted segment as dropped
    fails the disjointness check.

    `shortcut:` the child is killed with no drain in flight, so this proves the accounting for
    a buffered window, not for a segment mid-upload.
    """
    result = _run_child(tmp_path, mode="before_flush", first=5, second=7)

    assert result.returncode == -signal.SIGKILL
    appended = result.state["appended"]
    dropped = result.state["dropped_at_kill"]
    depth = result.state["depth_at_kill"]
    assert appended == 12
    assert result.persisted_rows == 5, "the flushed window must survive the kill"
    assert depth == 7, f"buffer depth at kill was {depth}, expected the 7 unflushed frames"
    assert dropped == 0

    assert appended - result.persisted_rows <= dropped + depth, (
        f"{appended} appended, {result.persisted_rows} persisted, {dropped} dropped, "
        f"{depth} buffered: the difference exceeded what the counters account for"
    )
    # Nothing is both persisted and counted as lost: the two sets are disjoint and in order.
    assert sorted(result.persisted_market_ids) == sorted(f"m{i}" for i in range(5))
    assert result.recorded_rows == 5


# ------------------------------- 5. a backwards wall-clock step


def test_a_backwards_wall_clock_step_neither_forces_nor_stalls_a_flush(
    build: Callable[..., Harness],
) -> None:
    """Rotation is monotonic; the wall clock only decides plausibility.

    Failure mode caught: a drainer that computes `elapsed` from `now_s()`. A step backwards
    makes `elapsed` negative (so the rotation never fires and capture stalls) or, if the
    writer compares an absolute deadline, fires once per frame (so every frame becomes its
    own tiny object). Both are invisible in a suite that only steps the clock forward.
    """
    clock = SteppingClock(now=BASE_MS / 1000.0)
    harness = build(clock=clock, bronze_rotate_seconds=300.0, bronze_rotate_bytes=1 << 20)

    assert harness.writer.append(frame(MIDNIGHT_MS - 3_600_000))
    assert harness.writer.append(frame(MIDNIGHT_MS - 1))

    # The clock is corrected backwards three hours, across the day boundary the frames sit
    # on, while monotonic time advances by only a third of the rotation window.
    clock.step_wall(-3 * 3600.0)
    clock.advance(100.0)
    time.sleep(0.7)  # longer than one drainer tick, and no longer
    assert harness.insert.segments == [], "a backwards step must not force a flush"

    # The window still expires on monotonic time alone.
    clock.advance(250.0)
    assert _wait_until(lambda: len(harness.insert.segments) == 1), "the flush stalled"

    segment = harness.insert.segments[0]
    _assert_key_agrees_with_its_frames(segment, harness.store.objects[segment.object_key])

    # A frame placed before the step is a different hour, so it opens a second run and both
    # keys must still agree with their own rows.
    assert harness.writer.append(frame(MIDNIGHT_MS - 2 * 3_600_000, market_id="early"))
    assert harness.writer.flush() is True
    assert len(harness.insert.segments) == 2
    for written in harness.insert.segments:
        _assert_key_agrees_with_its_frames(written, harness.store.objects[written.object_key])


def test_a_backwards_hour_step_never_mixes_two_hours_in_one_key(
    build: Callable[..., Harness],
) -> None:
    """The partition is derived from each frame's `ts_recv_ms`, never from the clock.

    Failure mode caught: a writer that stamps the run with `dt_hour(clock.now_s() * 1000)` at
    flush time. After a backwards step the file's rows belong to hour 21 while its key says
    hour 23, and a replay that queries by prefix misses them.
    """
    clock = SteppingClock(now=BASE_MS / 1000.0)
    harness = build(clock=clock, bronze_rotate_seconds=300.0)

    hour_23 = MIDNIGHT_MS - 60_000
    hour_21 = MIDNIGHT_MS - 3 * 3_600_000
    assert harness.writer.append(frame(hour_23, market_id="late"))
    clock.step_wall(-3 * 3600.0)
    assert harness.writer.append(frame(hour_21, market_id="early"))
    assert harness.writer.flush() is True

    assert len(harness.insert.segments) == 2
    by_hour = {segment.hour: segment for segment in harness.insert.segments}
    assert set(by_hour) == {23, 21}
    for segment in harness.insert.segments:
        _assert_key_agrees_with_its_frames(segment, harness.store.objects[segment.object_key])


# -------------------------------------------- 6. the 24 h plausibility window


def test_a_ts_recv_ms_48h_from_the_clock_is_refused_and_counted_per_frame(
    build: Callable[..., Harness],
) -> None:
    """Decision 17: a 48 h offset is refused, and the refusal count is per frame.

    Failure mode caught: a whole-segment refusal (or a whole-segment write). The bad frames
    are dropped one for one, the good frames in the same call are still written, and the
    count matches the number refused rather than the number of segments.
    """
    harness = build()
    before_error, before_ok = _outcome("error"), _outcome("ok")

    frames = [
        frame(BASE_MS, market_id="good0"),
        frame(BASE_MS + 1, market_id="good1"),
        frame(BASE_MS + 2 * DAY_MS, market_id="future"),
        frame(BASE_MS - 2 * DAY_MS, market_id="past"),
    ]
    segments = harness.writer.write_batch(frames)

    assert _outcome("error") == before_error + 2, "two refused frames, whatever the split"
    assert _outcome("ok") == before_ok + 2
    assert harness.insert.rows == 2
    assert len(harness.store.objects) == 1
    written = _frames_in(next(iter(harness.store.objects.values())))["market_id"].to_list()
    assert sorted(written) == ["good0", "good1"]
    assert [segment.row_count for segment in segments] == [2]


def test_the_24h_boundary_is_written_inside_and_refused_one_millisecond_outside(
    build: Callable[..., Harness],
) -> None:
    """The window is closed at exactly 24 h, from both sides.

    Failure mode caught: an exclusive comparison, which silently refuses a frame captured at
    the window edge, and a one-sided comparison, which accepts a stamp a day in the future and
    writes it into a partition the engine's window queries never scan.
    """
    harness = build()
    before_error, before_ok = _outcome("error"), _outcome("ok")

    inside_ahead = harness.writer.write_batch([frame(BASE_MS + DAY_MS, market_id="edge_ahead")])
    inside_behind = harness.writer.write_batch([frame(BASE_MS - DAY_MS, market_id="edge_behind")])
    outside_ahead = harness.writer.write_batch([frame(BASE_MS + DAY_MS + 1, market_id="out_a")])
    outside_behind = harness.writer.write_batch([frame(BASE_MS - DAY_MS - 1, market_id="out_b")])

    assert len(inside_ahead) == 1
    assert len(inside_behind) == 1
    assert outside_ahead == []
    assert outside_behind == []
    assert _outcome("ok") == before_ok + 2
    assert _outcome("error") == before_error + 2
    assert len(harness.store.objects) == 2


# ------------------------------------------- 7. the buffer bound, inclusive or exclusive


@functools.lru_cache(maxsize=1)
def _measured_frame_bytes(tmp_path_root: Path) -> int:
    """The writer's own per-frame accounting, discovered through `append` alone.

    Found by bisection over `bronze_buffer_bytes`: the smallest bound that admits a second
    identical frame is exactly `2 * frame bytes`, because a frame is admitted when the buffered
    total after it is `<=` the bound. No private constant is imported, so this stays a
    black-box probe; a change to the accounting rule moves the answer rather than breaking it.
    """
    probe = frame()
    low, high = 2, 1 << 16
    while low < high:
        middle = (low + high) // 2
        writer = BronzeWriter(
            venue=VENUE,
            channel=CHANNEL,
            settings=_settings(tmp_path_root / f"probe-{middle}", bronze_buffer_bytes=middle),
            store=FakeStore(),
            insert=FakeInserter(),
            clock=FakeClock(now=BASE_MS / 1000.0),
            retry=RetryPolicy(max_attempts=1),
        )
        try:
            if writer.append(probe) and writer.append(probe):
                high = middle
            else:
                low = middle + 1
        finally:
            writer.close(timeout_s=10.0)
    return low // 2


def test_a_frame_is_refused_above_the_buffer_bound_and_admitted_at_it(
    build: Callable[..., Harness], tmp_path: Path
) -> None:
    """The byte bound is inclusive: a frame that lands the total exactly on it is buffered.

    Failure mode caught: an exclusive comparison, which refuses one frame early and, more
    importantly, leaves the plan's "a drop happens only on buffer exhaustion inside the stated
    byte bound" describing a bound nobody can compute. `dropped` must rise by exactly the
    refused frames, because the success ratio is computed from these counters.
    """
    frame_bytes = _measured_frame_bytes(tmp_path)
    assert frame_bytes > 0

    at_bound = build(bronze_buffer_bytes=2 * frame_bytes)
    before = _outcome("dropped")
    assert at_bound.writer.append(frame()) is True
    assert at_bound.writer.append(frame()) is True, "a frame at exactly the bound must fit"
    assert at_bound.writer.append(frame()) is False
    assert _outcome("dropped") == before + 1

    under_bound = build(bronze_buffer_bytes=2 * frame_bytes - 1)
    before = _outcome("dropped")
    assert under_bound.writer.append(frame()) is True
    assert under_bound.writer.append(frame()) is False, "one byte short must refuse"
    assert under_bound.writer.append(frame()) is False
    assert _outcome("dropped") == before + 2


def test_an_oversized_first_frame_is_still_accepted(build: Callable[..., Harness]) -> None:
    """A single frame larger than the whole bound is buffered when the buffer is empty.

    Failure mode caught: a writer that refuses every oversized frame, which would wedge a
    channel whose first message after a rotation is larger than the configured bound and then
    refuse every frame after it, because the buffer never leaves empty.
    """
    harness = build(bronze_buffer_bytes=1)
    assert harness.writer.append(frame(payload=b"x" * 4096)) is True


# ------------------------------------------- 8. spill eviction with equal mtimes


def test_equal_spill_mtimes_evict_the_documented_oldest_by_name(
    build: Callable[..., Harness], tmp_path: Path
) -> None:
    """Eviction is oldest-first with a deterministic tie-break, counted per sidecar.

    Failure mode caught: `iterdir` order used as the queue order. On APFS and ext4 that order
    is unrelated to age, so with equal mtimes (two segments spilled in the same millisecond,
    which is the normal case during an outage) the victim is arbitrary; two runs of the same
    incident then disagree about which frames are gone, and `dropped` is attributed to a
    segment nobody can name.
    """
    # Phase one: measure one spilled segment, because the budget is a byte count.
    probe_harness = build(store=_FailingStore())
    probe_harness.writer.write_batch(batch(3, prefix="p"))
    one_segment = sum(entry.stat().st_size for entry in probe_harness.pending.iterdir())
    assert one_segment > 0

    harness = build(
        store=_FailingStore(),
        bronze_spill_dir=tmp_path / "bounded",
        spill_buffer_bytes=int(one_segment * 2.5),
    )
    before = _outcome("dropped")

    harness.writer.write_batch(batch(3, prefix="a"))
    harness.writer.write_batch(batch(3, prefix="b"))
    first_two = sorted(entry.name for entry in harness.pending.glob("*.json"))
    assert len(first_two) == 2

    # Both entries claim the same instant, which is what an outage produces.
    same_mtime = 1_500_000_000_000_000_000
    for entry in harness.pending.iterdir():
        os.utime(entry, ns=(same_mtime, same_mtime))
    assert len({entry.stat().st_mtime_ns for entry in harness.pending.glob("*.json")}) == 1

    victim_name = first_two[0]
    victim_rows = json.loads((harness.pending / victim_name).read_text(encoding="utf-8"))[
        "row_count"
    ]
    harness.writer.write_batch(batch(3, prefix="c"))

    survivors = sorted(entry.name for entry in harness.pending.glob("*.json"))
    assert victim_name not in survivors, "the tie-break evicted a different file"
    assert len(survivors) == 2
    assert _outcome("dropped") == before + victim_rows, (
        "dropped must be the evicted sidecar's row_count and nothing else"
    )


class _FailingStore(FakeStore):
    """A store that is down: every attempt fails, so every segment spills."""

    def put(self, key: str, path: Path) -> None:
        self.puts.append(key)
        raise ObjectStoreError("store down")

    def head(self, key: str) -> int | None:
        raise ObjectStoreError("store down")


# ------------------------------- 9. missing partition vs generic failure vs duplicate


def test_missing_partition_spills_the_sidecar_alone_and_keeps_the_object(
    build: Callable[..., Harness],
) -> None:
    """A deploy problem is not a data problem: the object stays, only the pointer is pending.

    Failure mode caught: re-uploading a segment whose frames are already in bronze, which
    turns one deploy mistake into a doubled upload for every buffered segment.
    """
    harness = build()
    before_error = _outcome("error")
    harness.insert.fail_with = MissingPartitionError("raw_segment has no child for this dt")

    assert harness.writer.write_batch(batch(2)) == []

    assert _outcome("error") == before_error + 2
    assert len(harness.store.objects) == 1
    assert list(harness.pending.glob("*.parquet")) == []
    assert len(list(harness.pending.glob("*.json"))) == 1


def test_a_generic_insert_failure_is_treated_exactly_like_a_missing_partition(
    build: Callable[..., Harness],
) -> None:
    """An unreachable database takes the same path as a missing child.

    Failure mode caught: a writer whose recovery path covers only the named exception, so a
    connection reset loses the pointer for good while a missing partition is retried.
    """
    harness = build()
    before_error = _outcome("error")
    harness.insert.fail_with = RuntimeError("connection reset by peer")

    assert harness.writer.write_batch(batch(2)) == []

    assert _outcome("error") == before_error + 2
    assert len(harness.store.objects) == 1
    assert len(list(harness.pending.glob("*.json"))) == 1

    harness.insert.fail_with = None
    before_ok = _outcome("ok")
    assert harness.writer.flush() is True
    assert _outcome("ok") == before_ok + 2
    assert list(harness.pending.iterdir()) == []
    assert len(harness.store.objects) == 1, "the recovery must not upload the object twice"


def test_a_duplicate_insert_is_ok_and_clears_its_spill_entry(
    build: Callable[..., Harness],
) -> None:
    """Decision 13: `False` from the insert means the frames are already durable, so `ok`.

    Failure mode caught: a writer that treats `False` as a failure and leaves the sidecar in
    the spill forever. The queue then never empties, the budget fills with entries that can
    never succeed, and the oldest real frames are evicted to make room for them.
    """
    harness = build()
    harness.insert.fail_with = MissingPartitionError("deploy step not run")
    assert harness.writer.write_batch(batch(2)) == []
    assert len(list(harness.pending.glob("*.json"))) == 1

    harness.insert.fail_with = None
    harness.insert.duplicate = True
    before_ok, before_error = _outcome("ok"), _outcome("error")
    before_dropped = _outcome("dropped")
    assert harness.writer.flush() is True

    assert _outcome("ok") == before_ok + 2
    assert _outcome("error") == before_error
    assert _outcome("dropped") == before_dropped
    assert list(harness.pending.iterdir()) == []
    assert len(harness.store.objects) == 1


# ------------------------------------------- 10. the same batch twice


def test_the_same_batch_twice_is_one_object_one_row_and_a_second_ok(
    build: Callable[..., Harness],
) -> None:
    """The acceptance, stated as an attempt-level counter claim.

    Failure mode caught: a writer that counts a duplicate as `error` (which drives the
    success-ratio SLO red on every retry) or one that mints a second key for the same bytes
    (which doubles bronze for every replay).
    """
    harness = build()
    frames = batch(3)
    before_ok = _outcome("ok")

    first = harness.writer.write_batch(frames)
    second = harness.writer.write_batch(frames)

    assert len(first) == 1 and len(second) == 1
    assert first[0].object_key == second[0].object_key
    assert list(harness.store.objects) == [first[0].object_key]
    assert harness.insert.rows == 3
    assert len(harness.insert.segments) == 1
    assert _outcome("ok") == before_ok + 6, "both attempts are `ok`; the second is a duplicate"
    assert harness.store.head(first[0].object_key) == first[0].byte_size
    assert hashlib.sha256(harness.store.objects[first[0].object_key]).hexdigest() == first[0].sha256


# ------------------------------------------- 11. a mixed batch never lies about its key


def test_a_mixed_batch_splits_on_both_the_day_boundary_and_the_epoch_change(
    build: Callable[..., Harness],
) -> None:
    """Two partition triggers in one batch: four runs, each honest about its own prefix.

    Failure mode caught: splitting on the day but not on `conn_epoch` (the reconnect case),
    or splitting only between adjacent frames and dropping the check for a caller-supplied
    batch, which is the only path that can hand the writer a mixed list at all. The documented
    rule is *consecutive* frames sharing a partition, so the interleaved `a, c, b, d` below is
    four runs, not two: a run is closed by the frame that changes the partition.
    """
    harness = build()
    frames = [
        frame(BASE_MS, market_id="a", conn_epoch=1),
        frame(MIDNIGHT_MS + 1, market_id="c", conn_epoch=2),
        frame(MIDNIGHT_MS, market_id="b", conn_epoch=1),
        frame(BASE_MS + 1, market_id="d", conn_epoch=1),
    ]

    segments = harness.writer.write_batch(frames)

    assert len(segments) == 4, [segment.object_key for segment in segments]
    assert sum(segment.row_count for segment in segments) == 4
    for segment in segments:
        _assert_key_agrees_with_its_frames(segment, harness.store.objects[segment.object_key])
        # The acceptance the plan states directly: `head` resolves every key to `byte_size`.
        assert harness.store.head(segment.object_key) == segment.byte_size


def test_every_written_segment_resolves_to_its_recorded_size(
    build: Callable[..., Harness],
) -> None:
    """Every `raw_segment.object_key` resolves via `head` to `byte_size`, and vice versa.

    Failure mode caught: a size recorded from the in-RAM frame rather than from the file, or a
    row written for an object that was never uploaded. Both make the row a lie that no reader
    notices until a replay fails.
    """
    harness = build()
    frames = [*batch(4), frame(MIDNIGHT_MS + 5, market_id="late", conn_epoch=3)]
    segments = harness.writer.write_batch(frames)

    assert len(segments) == 2
    for segment in segments:
        assert harness.store.head(segment.object_key) == segment.byte_size
        assert len(harness.store.get(segment.object_key)) == segment.byte_size
    assert set(harness.store.objects) == {segment.object_key for segment in segments}
    assert {segment.object_key for segment in harness.insert.segments} == set(harness.store.objects)


# ------------------------------------------- 12. one drain at a time


def test_flush_returns_false_instead_of_running_a_second_concurrent_drain(
    build: Callable[..., Harness],
) -> None:
    """`flush()` waits for the in-flight drain with a deadline and never drains beside it.

    Failure mode caught: a `flush` that drains the buffer while the thread is mid-upload on
    the same run. Two drains over one buffer produce a `put` of a staged file the other drain
    already unlinked (a lost segment) or two rows for one object.
    """
    harness = build(bronze_rotate_bytes=1)
    harness.store.delay_s = 2.0
    assert harness.writer.append(frame())
    assert harness.store.in_put.wait(5.0), "the drain never started"

    started = time.monotonic()
    assert harness.writer.flush(timeout_s=0.1) is False, "a second drain ran concurrently"
    assert time.monotonic() - started < 1.0, "flush ignored its own deadline"

    harness.store.delay_s = 0.0
    assert harness.writer.flush(timeout_s=30.0) is True
    assert harness.insert.rows == 1
    assert len(harness.store.objects) == 1


# ----------------------------- 13. rotation triggers the implementer's suite does not cover


def test_the_byte_bound_alone_rotates_without_waiting_for_the_time_window(
    build: Callable[..., Harness], tmp_path: Path
) -> None:
    """`BRONZE_ROTATE_BYTES` is a rotation trigger, and the clock here never advances.

    Failure mode caught: a writer that implements only the time trigger. Under a burst the
    buffer then grows to `BRONZE_BUFFER_BYTES` and refuses frames — counted `dropped`, so it
    looks like a capacity problem rather than a missing trigger — while the byte bound that
    should have flushed hours earlier never fires.
    """
    frame_bytes = _measured_frame_bytes(tmp_path)
    harness = build(bronze_rotate_bytes=2 * frame_bytes, bronze_buffer_bytes=64 * frame_bytes)

    for index in range(4):
        assert harness.writer.append(frame(BASE_MS + index, market_id=f"m{index}"))

    assert _wait_until(lambda: len(harness.insert.segments) >= 1), (
        "the byte bound never rotated, so the buffer would only fill and refuse"
    )
    assert harness.writer.flush() is True
    assert harness.insert.rows == 4
    assert len(harness.insert.segments) == len(harness.store.objects)


def test_close_with_a_deadline_returns_without_dropping_the_buffer(
    build: Callable[..., Harness],
) -> None:
    """`close(timeout_s)` is a deadline on the join, not a licence to drop frames.

    Failure mode caught: a `close` that abandons the buffer when the join times out, which is
    the interesting case — the store is slow exactly when the process is being shut down.
    """
    harness = build(bronze_rotate_bytes=1)
    harness.store.delay_s = 0.5
    before_dropped = _outcome("dropped")
    assert harness.writer.append(frame())
    assert harness.store.in_put.wait(5.0)

    started = time.monotonic()
    harness.writer.close(timeout_s=0.05)
    elapsed = time.monotonic() - started

    assert elapsed < 0.4, f"close ignored its deadline ({elapsed:.2f}s)"
    assert _wait_until(lambda: harness.insert.rows == 1, timeout_s=5.0), (
        "the buffered frame was dropped by a close that timed out"
    )
    assert _outcome("dropped") == before_dropped


# ----------------------------- 14. the receive path under a stalled store


def test_append_p99_stays_under_50us_while_the_store_is_stalled(
    build: Callable[..., Harness],
) -> None:
    """The acceptance, measured here rather than taken from the implementer's suite.

    Failure mode caught: any I/O, clock read or store call on the receive path. The store is
    stalled for 2 s inside `put`, so a writer that shares a lock with the drain — or reads a
    gauge it has to fetch — shows up as a tail far above 50 µs.

    `shortcut:` 400 appends on one machine, so this bounds the lock wait on this CPU only; it
    is not a measurement under a concurrent GC or a co-located Postgres.
    """
    harness = build(bronze_rotate_bytes=1)
    harness.store.delay_s = 2.0
    assert harness.writer.append(frame())
    assert harness.store.in_put.wait(5.0), "the drain never started"

    durations: list[float] = []
    for index in range(400):
        start = time.perf_counter()
        assert harness.writer.append(frame(BASE_MS + index, market_id=f"m{index}"))
        durations.append(time.perf_counter() - start)
    harness.store.delay_s = 0.0

    durations.sort()
    p99 = durations[int(0.99 * len(durations)) - 1]
    # Printed so a CI log carries the measurement, not only the pass/fail.
    print(
        f"append n={len(durations)} p50={durations[len(durations) // 2] * 1e6:.2f}us "
        f"p99={p99 * 1e6:.2f}us max={durations[-1] * 1e6:.2f}us"
    )
    assert p99 < 50e-6, f"append p99 {p99 * 1e6:.1f}us with the store stalled"


# ----------------------------- 15. the spill is measured once and resumed, not reset


def test_a_resumed_writer_accounts_for_what_is_already_spilled(
    build: Callable[..., Harness], tmp_path: Path
) -> None:
    """`bronze_spill_bytes` reflects the queue on disk, not the queue this process created.

    Failure mode caught: a writer that starts `_pending_bytes` at zero and measures only its own
    spills. After a restart the gauge under-reports, the budget admits another full queue on
    top of what is already there, and the volume the bound was computed against overflows.
    """
    spill_dir = tmp_path / "resumed"
    pending = spill_dir / "pending"
    pending.mkdir(parents=True)
    digest = "a" * 64
    seeded = Segment(
        venue=VENUE,
        channel=CHANNEL,
        dt=date(2023, 11, 14),
        hour=22,
        epoch=1,
        sha256=digest,
        object_key=object_key(
            prefix=PREFIX,
            venue=VENUE,
            channel=CHANNEL,
            dt=date(2023, 11, 14),
            hour=22,
            epoch=1,
            sha256_hex=digest,
        ),
        byte_size=999,
        row_count=7,
        first_ts_ms=BASE_MS,
        last_ts_ms=BASE_MS,
    )
    sidecar = pending / f"{digest}.json"
    sidecar.write_text(sidecar_json(seeded), encoding="utf-8")
    seeded_bytes = sidecar.stat().st_size

    harness = build(bronze_spill_dir=spill_dir)
    # The pointer cannot be recorded, so the entry stays queued and the gauge is not cleared.
    harness.insert.fail_with = RuntimeError("database unreachable")
    assert harness.writer.append(frame())

    assert _wait_until(lambda: _sample("bronze_spill_bytes", {}) >= seeded_bytes), (
        "the resumed process ignored the bytes already on disk"
    )
    assert sidecar.exists()


# ------------------------------------------- findings: loss accounting


def test_an_unrecoverable_staging_failure_is_counted_dropped_not_error(
    build: Callable[..., Harness],
) -> None:
    """A batch that cannot even be staged is lost, and lost frames are `dropped`.

    Guards against the loss being counted `error`, which Decision 13 reserves for a segment a
    spill retry can still save. The oracle is Decision 13 plus the parent plan's "a drop is
    counted, never silent": the parent plan's own failure scenario list includes "disk spill
    exhausting the volume", so this is a case the design anticipates, and the counter it lands
    in is the one the operator uses to decide whether to page.
    """
    harness = build()
    assert harness.writer.append(frame())
    assert harness.writer.append(frame(BASE_MS + 1))
    before_error, before_dropped = _outcome("error"), _outcome("dropped")

    # The spill volume refuses new files, which is what a full disk looks like to mkstemp.
    harness.staging.mkdir(parents=True, exist_ok=True)
    os.chmod(harness.staging, stat.S_IRUSR | stat.S_IXUSR)
    try:
        assert harness.writer.flush(timeout_s=20.0) is True
    finally:
        os.chmod(harness.staging, stat.S_IRWXU)

    assert harness.store.objects == {}
    assert list(harness.pending.iterdir()) == [], "nothing is queued, so nothing is retryable"
    assert _outcome("dropped") == before_dropped + 2, "lost frames must be counted as dropped"
    assert _outcome("error") == before_error, "nothing reached the spill, so nothing is `error`"


def test_a_segment_counted_dropped_is_not_also_counted_error(
    build: Callable[..., Harness],
) -> None:
    """Every frame lands in exactly one outcome, because the ratio is computed from them.

    Guards against the double count: an upload failure that also fails to spill used to be
    counted `dropped` by the spill and `error` by the persist path, so the ratio divided by a
    denominator larger than the population. The oracle is the parent plan's SLO:
    `bronze_writes_total{outcome}` is the success ratio's numerator and denominator, and a
    frame counted twice deflates it without any frame being written twice.
    """
    harness = build(store=_FailingStore())
    before_error = _outcome("error")
    before_dropped = _outcome("dropped")

    assert harness.writer.append(frame())
    assert harness.writer.append(frame(BASE_MS + 1))
    # The spill volume is part of the same outage: readable, not writable. `_spill`'s first
    # `os.replace` is what fails, which is the disk-full case.
    harness.pending.mkdir(parents=True, exist_ok=True)
    os.chmod(harness.pending, stat.S_IRUSR | stat.S_IXUSR)
    try:
        assert harness.writer.flush(timeout_s=20.0) is True
    finally:
        os.chmod(harness.pending, stat.S_IRWXU)

    dropped = _outcome("dropped") - before_dropped
    error = _outcome("error") - before_error
    assert dropped == 2
    assert error == 0, f"the same 2 frames were counted {dropped} dropped and {error} error"


def test_an_unusable_spill_volume_loses_no_frame_silently(
    build: Callable[..., Harness],
) -> None:
    """Every appended frame is either persisted or counted; a broken volume is not an excuse.

    Guards against a drainer that dies of an unusable spill volume and leaves `close()` joining
    a thread that already returned, which loses the whole buffer with every counter at zero.
    The oracle is the parent plan's Security-and-operations rule: "when the bound is reached the
    writer degrades to an explicit refusal with a drop counter", and D-03's "a drop is counted,
    never silent".
    """
    harness = build()
    harness.spill.mkdir(parents=True, exist_ok=True)
    os.chmod(harness.spill, stat.S_IRUSR | stat.S_IXUSR)
    before_error, before_dropped, before_ok = (
        _outcome("error"),
        _outcome("dropped"),
        _outcome("ok"),
    )
    try:
        appended = sum(1 for index in range(3) if harness.writer.append(frame(BASE_MS + index)))
        assert appended == 3
        harness.writer.close(timeout_s=10.0)
    finally:
        os.chmod(harness.spill, stat.S_IRWXU)

    persisted = harness.insert.rows
    lost = _outcome("dropped") - before_dropped + _outcome("error") - before_error
    # `close()` must have ended the drainer and then drained the buffer on this thread; a
    # thread that is still alive here would mean a second drain is racing the assertions.
    assert harness.writer._thread is not None
    assert harness.writer._thread.is_alive() is False
    assert persisted + lost >= 3, (
        f"{appended} frames appended, {persisted} persisted, {lost} counted as lost: "
        f"{appended - persisted - lost} frames vanished with no counter (ok delta "
        f"{_outcome('ok') - before_ok})"
    )


# ----------------------------- regressions in the changed paths


def test_close_on_the_normal_path_drains_once_and_counts_once(
    build: Callable[..., Harness],
) -> None:
    """The new post-join `flush()` is a no-op when the drainer did its job, not a second write.

    Guards the `close()` change: the drainer drains on `closing`, then `close()` flushes again
    because the thread is no longer alive. A second drain over the same frames would double
    count `ok`, or write a second object for one buffered window.
    """
    harness = build()
    before_ok, before_dropped = _outcome("ok"), _outcome("dropped")
    for index in range(3):
        assert harness.writer.append(frame(BASE_MS + index, market_id=f"m{index}"))

    harness.writer.close(timeout_s=20.0)

    assert len(harness.store.objects) == 1
    assert harness.insert.rows == 3
    assert len(harness.insert.segments) == 1
    assert _outcome("ok") == before_ok + 3, "the frames were counted more than once"
    assert _outcome("dropped") == before_dropped


def test_a_resumed_spill_dir_is_evicted_down_to_the_budget_before_it_is_retried(
    build: Callable[..., Harness], tmp_path: Path
) -> None:
    """A restart is not an exemption from the budget, and the resumed victim is deterministic.

    Guards the new `_ensure_spill` -> `_enforce_spill_budget` call: a queue resumed over budget
    must be evicted before the drain walk, oldest first with the same name tie-break the live
    path uses, so a restart cannot leave a queue larger than the bound the volume was sized for.
    """
    spill_dir = tmp_path / "resumed-over-budget"
    pending = spill_dir / "pending"
    pending.mkdir(parents=True)

    def seed(digest: str, rows: int) -> Path:
        segment = Segment(
            venue=VENUE,
            channel=CHANNEL,
            dt=date(2023, 11, 14),
            hour=22,
            epoch=1,
            sha256=digest,
            object_key=object_key(
                prefix=PREFIX,
                venue=VENUE,
                channel=CHANNEL,
                dt=date(2023, 11, 14),
                hour=22,
                epoch=1,
                sha256_hex=digest,
            ),
            byte_size=999,
            row_count=rows,
            first_ts_ms=BASE_MS,
            last_ts_ms=BASE_MS,
        )
        path = pending / f"{digest}.json"
        path.write_text(sidecar_json(segment), encoding="utf-8")
        return path

    older = seed("b" * 64, 7)
    newer = seed("c" * 64, 5)
    # Equal mtimes, so the tie-break is the name and the expectation is computable.
    same_mtime = 1_500_000_000_000_000_000
    for entry in pending.iterdir():
        os.utime(entry, ns=(same_mtime, same_mtime))
    one_entry = max(older.stat().st_size, newer.stat().st_size)

    harness = build(bronze_spill_dir=spill_dir, spill_buffer_bytes=one_entry + 1)
    harness.insert.fail_with = RuntimeError("database unreachable")
    before = _outcome("dropped")

    assert harness.writer.flush() is True

    survivors = sorted(entry.name for entry in pending.glob("*.json"))
    assert older.name not in survivors, "the resumed queue was not evicted down to the budget"
    assert survivors == [newer.name]
    assert _outcome("dropped") == before + 7, "dropped must be the evicted sidecar's row_count"
    assert _sample("bronze_spill_bytes", {}) == newer.stat().st_size


def test_a_partial_spill_replace_leaves_no_orphan_in_the_queue(
    build: Callable[..., Harness],
) -> None:
    """A spill that half-succeeds counts the frames `dropped` once and queues no orphan.

    Guards the partial-rename leak: the moved Parquet used to survive with no sidecar, invisible
    to the sidecar glob that drives the drain and eviction walks, holding disk on the volume the
    writer needs to recover. The oracle is task 17's budget plus Decision 12: the queue is a set
    of sidecar-plus-object entries, so every file in it must be reachable by those walks.
    """

    class PartialReplaceStore(FakeStore):
        """Fails the upload and, while it holds the staged bytes, blocks the sidecar name."""

        pending_dir: Path | None = None

        def put(self, key: str, path: Path) -> None:
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            assert self.pending_dir is not None
            # A directory where the sidecar rename expects to land, so `os.replace` raises
            # after the Parquet file has already moved.
            (self.pending_dir / f"{digest}.json").mkdir(parents=True, exist_ok=True)
            raise ObjectStoreError("store down")

    store = PartialReplaceStore()
    harness = build(store=store)
    store.pending_dir = harness.pending
    before_dropped, before_error = _outcome("dropped"), _outcome("error")

    assert harness.writer.write_batch(batch(3)) == []

    assert _outcome("dropped") == before_dropped + 3
    assert _outcome("error") == before_error, "nothing reached the queue, so nothing is retryable"
    orphans = [entry.name for entry in harness.pending.glob("*.parquet")]
    assert orphans == [], f"orphan Parquet files no drain or eviction walk can see: {orphans}"


def test_a_persisted_segment_is_counted_ok_not_dropped(
    build: Callable[..., Harness],
) -> None:
    """A frame lands in one outcome, and a durable one lands in `ok`.

    Guards the misclassification: staging clean-up used to run before the `ok` count and raise,
    so a segment already durable (an object and a `raw_segment` row) was counted `dropped`. The
    oracle is Decision 13 read with the SLO that divides by these counters: `dropped` means no
    attempt can recover the frame, and an operator reading it re-ingests a window that is
    already in bronze.
    """

    class ReadOnlyAfterPutStore(FakeStore):
        """Succeeds, then makes the staging directory refuse the clean-up unlink."""

        staging: Path | None = None

        def put(self, key: str, path: Path) -> None:
            super().put(key, path)
            assert self.staging is not None
            os.chmod(self.staging, stat.S_IRUSR | stat.S_IXUSR)

    store = ReadOnlyAfterPutStore()
    harness = build(store=store)
    store.staging = harness.staging
    before_ok, before_dropped = _outcome("ok"), _outcome("dropped")

    try:
        assert harness.writer.append(frame())
        assert harness.writer.append(frame(BASE_MS + 1))
        assert harness.writer.flush(timeout_s=20.0) is True
    finally:
        os.chmod(harness.staging, stat.S_IRWXU)

    ok = _outcome("ok") - before_ok
    dropped = _outcome("dropped") - before_dropped
    assert harness.insert.rows == 2, "the frames are durable, so the counters must say so"
    assert ok == 2
    assert dropped == 0, f"2 persisted frames were also counted {dropped} as lost"
