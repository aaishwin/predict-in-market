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

from pme.bronze import spill as spill_mod
from pme.bronze.layout import dt_hour, object_key, parse_key
from pme.bronze.segment import RawFrame, Segment, sidecar_json
from pme.bronze.spill import SpillArea
from pme.bronze.writer import BronzeWriter, ObjectStoreError, rehash_object
from pme.platform.clock import FakeClock
from pme.platform.retry import RetryPolicy
from pme.platform.settings import Settings
from pme.store.raw_segment import MissingPartitionError

VENUE = "kalshi"
CHANNEL = "orderbook_delta"
PREFIX = "bronze"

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


class FakeStore:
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
    def get(self, key: str) -> bytes:
        blob = bytearray(self.objects[key])
        blob[len(blob) // 2] ^= 0xFF
        return bytes(blob)


class FakeInserter:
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
        self.now += seconds


def settings(spill_dir: Path, **overrides: object) -> Settings:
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
    created: list[BronzeWriter] = []

    def factory(
        *,
        store: FakeStore | None = None,
        clock: object | None = None,
        retry_attempts: int = 1,
        **overrides: object,
    ) -> Harness:
        spill_dir = Path(str(overrides.pop("bronze_spill_dir", tmp_path / "spill")))
        config = settings(spill_dir, **overrides)
        real_store = store if store is not None else FakeStore()
        insert = FakeInserter()
        real_clock = clock if clock is not None else FakeClock(now=BASE_MS / 1000.0)
        writer = BronzeWriter(
            venue=VENUE,
            channel=CHANNEL,
            settings=config,
            store=real_store,
            insert=insert,
            clock=real_clock,  # type: ignore[arg-type]
            retry=RetryPolicy(max_attempts=retry_attempts, base_delay_s=0.001, max_delay_s=0.002),
        )
        created.append(writer)
        return Harness(
            writer=writer, store=real_store, insert=insert, settings=config, clock=real_clock
        )

    yield factory
    for writer in created:
        writer.close(timeout_s=20.0)


def sample(name: str, labels: dict[str, str]) -> float:
    value = REGISTRY.get_sample_value(name, labels)
    return 0.0 if value is None else value


def outcome(outcome: str) -> float:
    return sample("bronze_writes_total", {"outcome": outcome})


def wait_until(predicate: Callable[[], bool], timeout_s: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def frames_in(blob: bytes) -> pl.DataFrame:
    return pl.read_parquet(io.BytesIO(blob))


def assert_key_agrees_with_its_frames(segment: Segment, blob: bytes) -> None:
    parsed = parse_key(segment.object_key, prefix=PREFIX)
    assert (parsed.dt, parsed.hour, parsed.epoch) == (segment.dt, segment.hour, segment.epoch)
    rows = frames_in(blob)
    assert rows.height == segment.row_count
    for ts_recv_ms, conn_epoch in zip(
        rows["ts_recv_ms"].to_list(), rows["conn_epoch"].to_list(), strict=True
    ):
        assert dt_hour(ts_recv_ms) == (parsed.dt, parsed.hour)
        assert conn_epoch == parsed.epoch


def test_a_truncated_upload_retries_then_spills_and_never_inserts_a_row(
    build: Callable[..., Harness],
) -> None:
    store = TruncatingStore(truncate_puts=99)
    harness = build(store=store, retry_attempts=3)
    before_ok, before_error = outcome("ok"), outcome("error")

    assert harness.writer.write_batch(batch(2)) == []

    assert len(store.puts) == 3, f"expected 3 attempts, saw {len(store.puts)}"
    assert outcome("ok") == before_ok
    assert outcome("error") == before_error + 2
    assert harness.insert.calls == 0
    assert harness.insert.segments == []
    assert len(list(harness.pending.glob("*.parquet"))) == 1
    assert len(list(harness.pending.glob("*.json"))) == 1


def test_a_truncated_upload_becomes_a_row_once_head_agrees(
    build: Callable[..., Harness],
) -> None:
    store = TruncatingStore(truncate_puts=99)
    harness = build(store=store)
    assert harness.writer.write_batch(batch(2)) == []
    assert harness.insert.calls == 0

    store.heal()
    before_ok = outcome("ok")
    assert harness.writer.flush() is True

    assert harness.insert.calls == 1
    assert harness.insert.rows == 2
    assert list(harness.pending.iterdir()) == []
    assert outcome("ok") == before_ok + 2
    segment = harness.insert.segments[0]
    assert store.head(segment.object_key) == segment.byte_size


def test_rehash_detects_same_size_corruption_the_head_size_check_cannot(
    build: Callable[..., Harness],
) -> None:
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
    assert rehash_object(harness.store, segment.object_key) == segment.sha256


def test_the_writer_verifies_the_size_and_not_merely_the_put_return(
    build: Callable[..., Harness],
) -> None:

    class VanishingStore(FakeStore):
        def head(self, key: str) -> int | None:
            return None

    harness = build(store=VanishingStore(), retry_attempts=2)
    before_error = outcome("error")

    assert harness.writer.write_batch(batch(1)) == []

    assert harness.insert.calls == 0
    assert outcome("error") == before_error + 1
    assert len(list(harness.pending.glob("*.parquet"))) == 1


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

    def path(self, key: str) -> Path:
        return self.root / key.replace("/", "__")

    def put(self, key: str, path: Path) -> None:
        blob = path.read_bytes()
        with self.path(key).open("wb") as handle:
            handle.write(blob)
            handle.flush()
            os.fsync(handle.fileno())

    def head(self, key: str) -> int | None:
        path = self.path(key)
        return path.stat().st_size if path.exists() else None

    def get(self, key: str) -> bytes:
        return self.path(key).read_bytes()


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


def run_child(tmp_path: Path, *, mode: str, first: int, second: int) -> KillResult:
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
    result = run_child(tmp_path, mode="after_flush", first=8, second=0)

    assert result.returncode == -signal.SIGKILL, (
        f"child exited {result.returncode}, stderr was not a SIGKILL: {result.returncode}"
    )
    assert result.state["appended"] == 8
    assert result.persisted_rows == 8, f"survived {result.persisted_rows} of 8 frames"
    assert result.recorded_rows == 8
    assert result.recorded_segments == 1
    assert sorted(result.persisted_market_ids) == sorted(f"m{i}" for i in range(8))


def test_sigkill_before_flush_loses_at_most_the_buffer_depth(tmp_path: Path) -> None:
    result = run_child(tmp_path, mode="before_flush", first=5, second=7)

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
    assert sorted(result.persisted_market_ids) == sorted(f"m{i}" for i in range(5))
    assert result.recorded_rows == 5


def test_a_backwards_wall_clock_step_neither_forces_nor_stalls_a_flush(
    build: Callable[..., Harness],
) -> None:
    clock = SteppingClock(now=BASE_MS / 1000.0)
    harness = build(clock=clock, bronze_rotate_seconds=300.0, bronze_rotate_bytes=1 << 20)

    assert harness.writer.append(frame(MIDNIGHT_MS - 3_600_000))
    assert harness.writer.append(frame(MIDNIGHT_MS - 1))

    clock.step_wall(-3 * 3600.0)
    clock.advance(100.0)
    time.sleep(0.7)
    assert harness.insert.segments == [], "a backwards step must not force a flush"

    clock.advance(250.0)
    assert wait_until(lambda: len(harness.insert.segments) == 1), "the flush stalled"

    segment = harness.insert.segments[0]
    assert_key_agrees_with_its_frames(segment, harness.store.objects[segment.object_key])

    assert harness.writer.append(frame(MIDNIGHT_MS - 2 * 3_600_000, market_id="early"))
    assert harness.writer.flush() is True
    assert len(harness.insert.segments) == 2
    for written in harness.insert.segments:
        assert_key_agrees_with_its_frames(written, harness.store.objects[written.object_key])


def test_a_backwards_hour_step_never_mixes_two_hours_in_one_key(
    build: Callable[..., Harness],
) -> None:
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
        assert_key_agrees_with_its_frames(segment, harness.store.objects[segment.object_key])


def test_a_ts_recv_ms_48h_from_the_clock_is_refused_and_counted_per_frame(
    build: Callable[..., Harness],
) -> None:
    harness = build()
    before_error, before_ok = outcome("error"), outcome("ok")

    frames = [
        frame(BASE_MS, market_id="good0"),
        frame(BASE_MS + 1, market_id="good1"),
        frame(BASE_MS + 2 * DAY_MS, market_id="future"),
        frame(BASE_MS - 2 * DAY_MS, market_id="past"),
    ]
    segments = harness.writer.write_batch(frames)

    assert outcome("error") == before_error + 2, "two refused frames, whatever the split"
    assert outcome("ok") == before_ok + 2
    assert harness.insert.rows == 2
    assert len(harness.store.objects) == 1
    written = frames_in(next(iter(harness.store.objects.values())))["market_id"].to_list()
    assert sorted(written) == ["good0", "good1"]
    assert [segment.row_count for segment in segments] == [2]


@pytest.mark.parametrize(
    ("delta_ms", "written"),
    [
        pytest.param(DAY_MS, 1, id="ahead-at-bound"),
        pytest.param(-DAY_MS, 1, id="behind-at-bound"),
        pytest.param(DAY_MS + 1, 0, id="ahead-one-ms-out"),
        pytest.param(-DAY_MS - 1, 0, id="behind-one-ms-out"),
    ],
)
def test_the_24h_boundary_is_written_inside_and_refused_one_millisecond_outside(
    build: Callable[..., Harness], delta_ms: int, written: int
) -> None:
    harness = build()
    before_error, before_ok = outcome("error"), outcome("ok")

    segments = harness.writer.write_batch([frame(BASE_MS + delta_ms, market_id=f"e{delta_ms}")])

    assert len(segments) == written
    assert outcome("ok") == before_ok + written
    assert outcome("error") == before_error + (1 - written)
    assert len(harness.store.objects) == written


@functools.lru_cache(maxsize=1)
def measured_frame_bytes(tmp_path_root: Path) -> int:
    probe = frame()
    low, high = 2, 1 << 16
    while low < high:
        middle = (low + high) // 2
        writer = BronzeWriter(
            venue=VENUE,
            channel=CHANNEL,
            settings=settings(tmp_path_root / f"probe-{middle}", bronze_buffer_bytes=middle),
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
    frame_bytes = measured_frame_bytes(tmp_path)
    assert frame_bytes > 0

    at_bound = build(bronze_buffer_bytes=2 * frame_bytes)
    before = outcome("dropped")
    assert at_bound.writer.append(frame()) is True
    assert at_bound.writer.append(frame()) is True, "a frame at exactly the bound must fit"
    assert at_bound.writer.append(frame()) is False
    assert outcome("dropped") == before + 1

    under_bound = build(bronze_buffer_bytes=2 * frame_bytes - 1)
    before = outcome("dropped")
    assert under_bound.writer.append(frame()) is True
    assert under_bound.writer.append(frame()) is False, "one byte short must refuse"
    assert under_bound.writer.append(frame()) is False
    assert outcome("dropped") == before + 2


def test_an_oversized_first_frame_is_still_accepted(build: Callable[..., Harness]) -> None:
    harness = build(bronze_buffer_bytes=1)
    assert harness.writer.append(frame(payload=b"x" * 4096)) is True


def test_equal_spill_mtimes_evict_the_documented_oldest_by_name(
    build: Callable[..., Harness], tmp_path: Path
) -> None:
    probe_harness = build(store=_FailingStore())
    probe_harness.writer.write_batch(batch(3, prefix="p"))
    one_segment = sum(entry.stat().st_size for entry in probe_harness.pending.iterdir())
    assert one_segment > 0

    harness = build(
        store=_FailingStore(),
        bronze_spill_dir=tmp_path / "bounded",
        spill_buffer_bytes=int(one_segment * 2.5),
    )
    before = outcome("dropped")

    harness.writer.write_batch(batch(3, prefix="a"))
    harness.writer.write_batch(batch(3, prefix="b"))
    first_two = sorted(entry.name for entry in harness.pending.glob("*.json"))
    assert len(first_two) == 2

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
    assert outcome("dropped") == before + victim_rows, (
        "dropped must be the evicted sidecar's row_count and nothing else"
    )


class _FailingStore(FakeStore):
    def put(self, key: str, path: Path) -> None:
        self.puts.append(key)
        raise ObjectStoreError("store down")

    def head(self, key: str) -> int | None:
        raise ObjectStoreError("store down")


@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(
            MissingPartitionError("raw_segment has no child for this dt"), id="missing-partition"
        ),
        pytest.param(RuntimeError("connection reset by peer"), id="generic-error"),
    ],
)
def test_an_insert_failure_spills_the_sidecar_alone_and_recovers_on_flush(
    build: Callable[..., Harness], failure: BaseException
) -> None:
    harness = build()
    before_error = outcome("error")
    harness.insert.fail_with = failure

    assert harness.writer.write_batch(batch(2)) == []

    assert outcome("error") == before_error + 2
    assert len(harness.store.objects) == 1
    assert list(harness.pending.glob("*.parquet")) == []
    assert len(list(harness.pending.glob("*.json"))) == 1

    harness.insert.fail_with = None
    before_ok = outcome("ok")
    assert harness.writer.flush() is True
    assert outcome("ok") == before_ok + 2
    assert list(harness.pending.iterdir()) == []
    assert len(harness.store.objects) == 1, "the recovery must not upload the object twice"


def test_a_duplicate_insert_is_ok_and_clears_its_spill_entry(
    build: Callable[..., Harness],
) -> None:
    harness = build()
    harness.insert.fail_with = MissingPartitionError("deploy step not run")
    assert harness.writer.write_batch(batch(2)) == []
    assert len(list(harness.pending.glob("*.json"))) == 1

    harness.insert.fail_with = None
    harness.insert.duplicate = True
    before_ok, before_error = outcome("ok"), outcome("error")
    before_dropped = outcome("dropped")
    assert harness.writer.flush() is True

    assert outcome("ok") == before_ok + 2
    assert outcome("error") == before_error
    assert outcome("dropped") == before_dropped
    assert list(harness.pending.iterdir()) == []
    assert len(harness.store.objects) == 1


def test_the_same_batch_twice_is_one_object_one_row_and_a_second_ok(
    build: Callable[..., Harness],
) -> None:
    harness = build()
    frames = batch(3)
    before_ok = outcome("ok")

    first = harness.writer.write_batch(frames)
    second = harness.writer.write_batch(frames)

    assert len(first) == 1 and len(second) == 1
    assert first[0].object_key == second[0].object_key
    assert list(harness.store.objects) == [first[0].object_key]
    assert harness.insert.rows == 3
    assert len(harness.insert.segments) == 1
    assert outcome("ok") == before_ok + 6, "both attempts are `ok`; the second is a duplicate"
    assert harness.store.head(first[0].object_key) == first[0].byte_size
    assert hashlib.sha256(harness.store.objects[first[0].object_key]).hexdigest() == first[0].sha256


def test_a_mixed_batch_splits_on_both_the_day_boundary_and_the_epoch_change(
    build: Callable[..., Harness],
) -> None:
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
        assert_key_agrees_with_its_frames(segment, harness.store.objects[segment.object_key])
        assert harness.store.head(segment.object_key) == segment.byte_size


def test_every_written_segment_resolves_to_its_recorded_size(
    build: Callable[..., Harness],
) -> None:
    harness = build()
    frames = [*batch(4), frame(MIDNIGHT_MS + 5, market_id="late", conn_epoch=3)]
    segments = harness.writer.write_batch(frames)

    assert len(segments) == 2
    for segment in segments:
        assert harness.store.head(segment.object_key) == segment.byte_size
        assert len(harness.store.get(segment.object_key)) == segment.byte_size
    assert set(harness.store.objects) == {segment.object_key for segment in segments}
    assert {segment.object_key for segment in harness.insert.segments} == set(harness.store.objects)


def test_flush_returns_false_instead_of_running_a_second_concurrent_drain(
    build: Callable[..., Harness],
) -> None:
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


def test_the_byte_bound_alone_rotates_without_waiting_for_the_time_window(
    build: Callable[..., Harness], tmp_path: Path
) -> None:
    frame_bytes = measured_frame_bytes(tmp_path)
    harness = build(bronze_rotate_bytes=2 * frame_bytes, bronze_buffer_bytes=64 * frame_bytes)

    for index in range(4):
        assert harness.writer.append(frame(BASE_MS + index, market_id=f"m{index}"))

    assert wait_until(lambda: len(harness.insert.segments) >= 1), (
        "the byte bound never rotated, so the buffer would only fill and refuse"
    )
    assert harness.writer.flush() is True
    assert harness.insert.rows == 4
    assert len(harness.insert.segments) == len(harness.store.objects)


def test_close_with_a_deadline_returns_without_dropping_the_buffer(
    build: Callable[..., Harness],
) -> None:
    harness = build(bronze_rotate_bytes=1)
    harness.store.delay_s = 0.5
    before_dropped = outcome("dropped")
    assert harness.writer.append(frame())
    assert harness.store.in_put.wait(5.0)

    started = time.monotonic()
    harness.writer.close(timeout_s=0.05)
    elapsed = time.monotonic() - started

    assert elapsed < 0.4, f"close ignored its deadline ({elapsed:.2f}s)"
    assert wait_until(lambda: harness.insert.rows == 1, timeout_s=5.0), (
        "the buffered frame was dropped by a close that timed out"
    )
    assert outcome("dropped") == before_dropped


def test_append_p99_stays_under_50us_while_the_store_is_stalled(
    build: Callable[..., Harness],
) -> None:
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
    print(
        f"append n={len(durations)} p50={durations[len(durations) // 2] * 1e6:.2f}us "
        f"p99={p99 * 1e6:.2f}us max={durations[-1] * 1e6:.2f}us"
    )
    assert p99 < 50e-6, f"append p99 {p99 * 1e6:.1f}us with the store stalled"


def pending_segment(digest: str, rows: int) -> Segment:
    return Segment(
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


def seed_pending_sidecar(pending: Path, digest: str, *, rows: int) -> Path:
    path = pending / f"{digest}.json"
    path.write_text(sidecar_json(pending_segment(digest, rows)), encoding="utf-8")
    return path


def test_a_resumed_writer_accounts_for_what_is_already_spilled(
    build: Callable[..., Harness], tmp_path: Path
) -> None:
    spill_dir = tmp_path / "resumed"
    pending = spill_dir / "pending"
    pending.mkdir(parents=True)
    digest = "a" * 64
    sidecar = seed_pending_sidecar(pending, digest, rows=7)
    seeded_bytes = sidecar.stat().st_size

    harness = build(bronze_spill_dir=spill_dir)
    harness.insert.fail_with = RuntimeError("database unreachable")
    assert harness.writer.append(frame())

    assert wait_until(lambda: sample("bronze_spill_bytes", {}) >= seeded_bytes), (
        "the resumed process ignored the bytes already on disk"
    )
    assert sidecar.exists()


def test_an_unrecoverable_staging_failure_is_counted_dropped_not_error(
    build: Callable[..., Harness],
) -> None:
    harness = build()
    assert harness.writer.append(frame())
    assert harness.writer.append(frame(BASE_MS + 1))
    before_error, before_dropped = outcome("error"), outcome("dropped")

    harness.staging.mkdir(parents=True, exist_ok=True)
    os.chmod(harness.staging, stat.S_IRUSR | stat.S_IXUSR)
    try:
        assert harness.writer.flush(timeout_s=20.0) is True
    finally:
        os.chmod(harness.staging, stat.S_IRWXU)

    assert harness.store.objects == {}
    assert list(harness.pending.iterdir()) == [], "nothing is queued, so nothing is retryable"
    assert outcome("dropped") == before_dropped + 2, "lost frames must be counted as dropped"
    assert outcome("error") == before_error, "nothing reached the spill, so nothing is `error`"


def test_a_segment_counted_dropped_is_not_also_counted_error(
    build: Callable[..., Harness],
) -> None:
    harness = build(store=_FailingStore())
    before_error = outcome("error")
    before_dropped = outcome("dropped")

    assert harness.writer.append(frame())
    assert harness.writer.append(frame(BASE_MS + 1))
    harness.pending.mkdir(parents=True, exist_ok=True)
    os.chmod(harness.pending, stat.S_IRUSR | stat.S_IXUSR)
    try:
        assert harness.writer.flush(timeout_s=20.0) is True
    finally:
        os.chmod(harness.pending, stat.S_IRWXU)

    dropped = outcome("dropped") - before_dropped
    error = outcome("error") - before_error
    assert dropped == 2
    assert error == 0, f"the same 2 frames were counted {dropped} dropped and {error} error"


def test_an_unusable_spill_volume_loses_no_frame_silently(
    build: Callable[..., Harness],
) -> None:
    harness = build()
    harness.spill.mkdir(parents=True, exist_ok=True)
    os.chmod(harness.spill, stat.S_IRUSR | stat.S_IXUSR)
    before_error, before_dropped, before_ok = (
        outcome("error"),
        outcome("dropped"),
        outcome("ok"),
    )
    try:
        appended = sum(1 for index in range(3) if harness.writer.append(frame(BASE_MS + index)))
        assert appended == 3
        harness.writer.close(timeout_s=10.0)
    finally:
        os.chmod(harness.spill, stat.S_IRWXU)

    persisted = harness.insert.rows
    lost = outcome("dropped") - before_dropped + outcome("error") - before_error
    assert harness.writer._thread is not None
    assert harness.writer._thread.is_alive() is False
    assert persisted + lost >= 3, (
        f"{appended} frames appended, {persisted} persisted, {lost} counted as lost: "
        f"{appended - persisted - lost} frames vanished with no counter (ok delta "
        f"{outcome('ok') - before_ok})"
    )


def test_close_on_the_normal_path_drains_once_and_counts_once(
    build: Callable[..., Harness],
) -> None:
    harness = build()
    before_ok, before_dropped = outcome("ok"), outcome("dropped")
    for index in range(3):
        assert harness.writer.append(frame(BASE_MS + index, market_id=f"m{index}"))

    harness.writer.close(timeout_s=20.0)

    assert len(harness.store.objects) == 1
    assert harness.insert.rows == 3
    assert len(harness.insert.segments) == 1
    assert outcome("ok") == before_ok + 3, "the frames were counted more than once"
    assert outcome("dropped") == before_dropped


def test_a_resumed_spill_dir_is_evicted_down_to_the_budget_before_it_is_retried(
    build: Callable[..., Harness], tmp_path: Path
) -> None:
    spill_dir = tmp_path / "resumed-over-budget"
    pending = spill_dir / "pending"
    pending.mkdir(parents=True)

    older = seed_pending_sidecar(pending, "b" * 64, rows=7)
    newer = seed_pending_sidecar(pending, "c" * 64, rows=5)
    same_mtime = 1_500_000_000_000_000_000
    for entry in pending.iterdir():
        os.utime(entry, ns=(same_mtime, same_mtime))
    one_entry = max(older.stat().st_size, newer.stat().st_size)

    harness = build(bronze_spill_dir=spill_dir, spill_buffer_bytes=one_entry + 1)
    harness.insert.fail_with = RuntimeError("database unreachable")
    before = outcome("dropped")

    assert harness.writer.flush() is True

    survivors = sorted(entry.name for entry in pending.glob("*.json"))
    assert older.name not in survivors, "the resumed queue was not evicted down to the budget"
    assert survivors == [newer.name]
    assert outcome("dropped") == before + 7, "dropped must be the evicted sidecar's row_count"
    assert sample("bronze_spill_bytes", {}) == newer.stat().st_size


def test_a_partial_spill_replace_leaves_no_orphan_in_the_queue(
    build: Callable[..., Harness],
) -> None:

    class PartialReplaceStore(FakeStore):
        pending_dir: Path | None = None

        def put(self, key: str, path: Path) -> None:
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            assert self.pending_dir is not None
            (self.pending_dir / f"{digest}.json").mkdir(parents=True, exist_ok=True)
            raise ObjectStoreError("store down")

    store = PartialReplaceStore()
    harness = build(store=store)
    store.pending_dir = harness.pending
    before_dropped, before_error = outcome("dropped"), outcome("error")

    assert harness.writer.write_batch(batch(3)) == []

    assert outcome("dropped") == before_dropped + 3
    assert outcome("error") == before_error, "nothing reached the queue, so nothing is retryable"
    orphans = [entry.name for entry in harness.pending.glob("*.parquet")]
    assert orphans == [], f"orphan Parquet files no drain or eviction walk can see: {orphans}"


def test_a_persisted_segment_is_counted_ok_not_dropped(
    build: Callable[..., Harness],
) -> None:

    class ReadOnlyAfterPutStore(FakeStore):
        staging: Path | None = None

        def put(self, key: str, path: Path) -> None:
            super().put(key, path)
            assert self.staging is not None
            os.chmod(self.staging, stat.S_IRUSR | stat.S_IXUSR)

    store = ReadOnlyAfterPutStore()
    harness = build(store=store)
    store.staging = harness.staging
    before_ok, before_dropped = outcome("ok"), outcome("dropped")

    try:
        assert harness.writer.append(frame())
        assert harness.writer.append(frame(BASE_MS + 1))
        assert harness.writer.flush(timeout_s=20.0) is True
    finally:
        os.chmod(harness.staging, stat.S_IRWXU)

    ok = outcome("ok") - before_ok
    dropped = outcome("dropped") - before_dropped
    assert harness.insert.rows == 2, "the frames are durable, so the counters must say so"
    assert ok == 2
    assert dropped == 0, f"2 persisted frames were also counted {dropped} as lost"


def test_enforce_budget_stops_when_a_full_pass_evicts_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    spill_dir = tmp_path / "stuck"
    pending = spill_dir / "pending"
    pending.mkdir(parents=True)
    sidecar = seed_pending_sidecar(pending, "a" * 64, rows=5)
    seeded = sum(entry.stat().st_size for entry in pending.iterdir())
    attempts: list[Path] = []

    def stuck_unlink(path: Path, sidecar: Path, event: str) -> int | None:
        attempts.append(path)
        if len(attempts) > 20:
            raise AssertionError("enforce_budget kept looping past a pass that evicted nothing")
        return None

    monkeypatch.setattr(spill_mod, "unlink_pending", stuck_unlink)
    area = SpillArea(spill_dir, buffer_bytes=1)
    area.ensure()
    assert area.pending_bytes == seeded > area.budget
    assert sidecar.exists(), "the stub unlink must not have removed the sidecar"

    attempts.clear()
    area.enforce_budget()

    assert len(attempts) == 2, f"expected one sidecar+parquet pass then a stop, saw {attempts}"
    assert sample("bronze_spill_bytes", {}) == seeded, (
        "the gauge must still be set after a pass that evicted nothing"
    )


@pytest.mark.parametrize("ordering", ["equal-mtimes", "reverse-mtimes"])
def test_three_pending_sidecars_over_budget_evict_oldest_first_and_stop_at_the_budget(
    build: Callable[..., Harness], tmp_path: Path, ordering: str
) -> None:
    spill_dir = tmp_path / f"evict-{ordering}"
    pending = spill_dir / "pending"
    pending.mkdir(parents=True)
    rows_by_name = {"d" * 64: 11, "e" * 64: 13, "f" * 64: 17}
    seeded = {
        digest: seed_pending_sidecar(pending, digest, rows=rows)
        for digest, rows in rows_by_name.items()
    }
    old, middle, new = (seeded["d" * 64], seeded["e" * 64], seeded["f" * 64])
    base_mtime = 1_500_000_000_000_000_000
    if ordering == "equal-mtimes":
        for entry in seeded.values():
            os.utime(entry, ns=(base_mtime, base_mtime))
        expected_evicted = ["d" * 64, "e" * 64]
        expected_survivor = "f" * 64
    else:
        os.utime(old, ns=(base_mtime + 2, base_mtime + 2))
        os.utime(middle, ns=(base_mtime + 1, base_mtime + 1))
        os.utime(new, ns=(base_mtime, base_mtime))
        expected_evicted = ["f" * 64, "e" * 64]
        expected_survivor = "d" * 64

    sizes = {path.stat().st_size for path in seeded.values()}
    assert len(sizes) == 1, f"the seeded sidecars differ in size: {sorted(seeded.values())}"
    one_sidecar = sizes.pop()
    harness = build(bronze_spill_dir=spill_dir, spill_buffer_bytes=one_sidecar + 1)
    harness.insert.fail_with = RuntimeError("database unreachable")
    before_dropped = outcome("dropped")

    assert harness.writer.flush() is True

    survivors = sorted(entry.name for entry in pending.glob("*.json"))
    assert survivors == [f"{expected_survivor}.json"], (
        f"{ordering}: survivors {survivors} instead of only {expected_survivor}"
    )
    expected_lost = sum(rows_by_name[digest] for digest in expected_evicted)
    assert outcome("dropped") == before_dropped + expected_lost, (
        f"{ordering}: dropped must be the evicted row_counts {expected_lost} and nothing else"
    )
    assert sample("bronze_spill_bytes", {}) == one_sidecar, (
        f"{ordering}: the gauge must report the remaining sidecar alone"
    )
