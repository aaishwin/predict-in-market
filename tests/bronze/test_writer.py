import gc
import hashlib
import io
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl
import pytest
from prometheus_client import REGISTRY

from pme.bronze.layout import dt_hour, parse_key
from pme.bronze.segment import RawFrame, Segment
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


def frame(
    ts_recv_ms: int = BASE_MS,
    *,
    market_id: str = "m1",
    conn_epoch: int = 1,
    payload: bytes = b'{"a":1}',
) -> RawFrame:
    return RawFrame(
        market_id=market_id,
        ts_recv_ms=ts_recv_ms,
        ts_exchange_ms=None,
        conn_epoch=conn_epoch,
        seq=1,
        clock_value="c",
        payload=payload,
    )


def batch(count: int, *, market_id: str = "m") -> list[RawFrame]:
    return [frame(BASE_MS + index, market_id=f"{market_id}{index}") for index in range(count)]


class FakeStore:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.puts: list[str] = []
        self.fail_with: BaseException | None = None
        self.delay_s = 0.0
        self.in_put = threading.Event()

    def put(self, key: str, path: Path) -> None:
        self.puts.append(key)
        self.in_put.set()
        if self.delay_s:
            time.sleep(self.delay_s)
        if self.fail_with is not None:
            raise self.fail_with
        self.objects[key] = path.read_bytes()

    def head(self, key: str) -> int | None:
        if self.fail_with is not None:
            raise self.fail_with
        blob = self.objects.get(key)
        return None if blob is None else len(blob)

    def get(self, key: str) -> bytes:
        return self.objects[key]


class FakeInserter:
    def __init__(self) -> None:
        self.segments: list[Segment] = []
        self.fail_with: BaseException | None = None
        self._keys: set[tuple[str, str, str, date]] = set()

    def __call__(self, segment: Segment) -> bool:
        if self.fail_with is not None:
            raise self.fail_with
        key = (segment.venue, segment.channel, segment.sha256, segment.dt)
        if key in self._keys:
            return False
        self._keys.add(key)
        self.segments.append(segment)
        return True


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
    clock: FakeClock
    settings: Settings

    @property
    def pending(self) -> Path:
        return self.settings.bronze_spill_dir / "pending"


@pytest.fixture
def build(tmp_path: Path) -> Iterator[Callable[..., Harness]]:
    created: list[BronzeWriter] = []

    def factory(**overrides: object) -> Harness:
        spill_dir = overrides.pop("bronze_spill_dir", tmp_path / "spill")
        settings = _settings(Path(str(spill_dir)), **overrides)
        store, insert, clock = FakeStore(), FakeInserter(), FakeClock(now=BASE_MS / 1000.0)
        writer = BronzeWriter(
            venue=VENUE,
            channel=CHANNEL,
            settings=settings,
            store=store,
            insert=insert,
            clock=clock,
            retry=RetryPolicy(max_attempts=1),
        )
        created.append(writer)
        return Harness(writer=writer, store=store, insert=insert, clock=clock, settings=settings)

    yield factory
    for writer in created:
        writer.close(timeout_s=20.0)


def _wait_until(predicate: Callable[[], bool], timeout_s: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def _counter(outcome: str) -> float:
    value = REGISTRY.get_sample_value("bronze_writes_total", {"outcome": outcome})
    return 0.0 if value is None else value


def _frames_in(blob: bytes) -> pl.DataFrame:
    return pl.read_parquet(io.BytesIO(blob))


def test_rotate_seconds_flushes_exactly_once(build: Callable[..., Harness]) -> None:
    harness = build()
    assert harness.writer.append(frame())

    assert harness.clock.monotonic_s() == 0.0
    harness.clock.advance(300.0)

    assert _wait_until(lambda: len(harness.insert.segments) == 1)
    time.sleep(1.0)
    assert len(harness.insert.segments) == 1
    assert len(harness.store.objects) == 1
    assert harness.insert.segments[0].row_count == 1


def test_utc_day_rollover_yields_one_segment_per_day(
    build: Callable[..., Harness],
) -> None:
    harness = build()
    midnight_ms = (BASE_MS // DAY_MS) * DAY_MS + DAY_MS
    assert harness.writer.append(frame(midnight_ms - 1))
    assert harness.writer.append(frame(midnight_ms))

    assert _wait_until(lambda: len(harness.insert.segments) == 1)
    assert harness.insert.segments[0].dt == date(2023, 11, 14)
    assert harness.writer.flush()
    assert len(harness.insert.segments) == 2

    days = set()
    for segment in harness.insert.segments:
        parsed = parse_key(segment.object_key, prefix=PREFIX)
        assert parsed.dt == segment.dt
        assert parsed.hour == segment.hour
        days.add(segment.dt)
        for ts_recv_ms in _frames_in(harness.store.objects[segment.object_key])["ts_recv_ms"]:
            assert dt_hour(ts_recv_ms) == (segment.dt, segment.hour)
    assert len(days) == 2


def test_epoch_change_yields_two_segments(build: Callable[..., Harness]) -> None:
    harness = build()
    assert harness.writer.append(frame(BASE_MS, conn_epoch=1))
    assert harness.writer.append(frame(BASE_MS + 1, conn_epoch=1))
    assert harness.writer.append(frame(BASE_MS + 2, conn_epoch=2))

    assert _wait_until(lambda: len(harness.insert.segments) == 1)
    assert harness.writer.flush()
    assert [segment.epoch for segment in harness.insert.segments] == [1, 2]
    assert [segment.row_count for segment in harness.insert.segments] == [2, 1]


def test_append_p99_stays_under_50us_while_the_store_stalls(
    build: Callable[..., Harness],
) -> None:
    harness = build(bronze_rotate_bytes=1)
    harness.store.delay_s = 2.0
    assert harness.writer.append(frame())
    assert harness.store.in_put.wait(5.0)

    measured: list[float] = []
    try:
        for _ in range(3):
            durations: list[float] = []
            gc.disable()
            try:
                for index in range(1000):
                    start = time.perf_counter()
                    assert harness.writer.append(frame(BASE_MS + index, market_id=f"m{index}"))
                    durations.append(time.perf_counter() - start)
            finally:
                gc.enable()
            durations.sort()
            measured.append(durations[int(0.99 * len(durations)) - 1])
            if measured[-1] < 50e-6:
                break
    finally:
        harness.store.delay_s = 0.0

    assert min(measured) < 50e-6, (
        f"append p99 {min(measured) * 1e6:.1f}us over {len(measured)} runs"
    )


def test_append_refuses_only_at_the_buffer_bound(build: Callable[..., Harness]) -> None:
    harness = build(bronze_buffer_bytes=200)
    before = _counter("dropped")

    assert harness.writer.append(frame())
    assert not harness.writer.append(frame(BASE_MS + 1))

    assert _counter("dropped") == before + 1


def test_a_drainer_exception_counts_dropped_and_the_thread_survives(
    build: Callable[..., Harness],
) -> None:
    harness = build(bronze_rotate_bytes=1)
    before = _counter("dropped")
    harness.store.fail_with = ValueError("not an ObjectStoreError: escapes every handler")

    assert harness.writer.append(frame())
    assert _wait_until(lambda: _counter("dropped") == before + 1)
    assert harness.insert.segments == []

    harness.store.fail_with = None
    assert harness.writer.append(frame(BASE_MS + 1))
    assert _wait_until(lambda: len(harness.insert.segments) == 1)
    assert harness.insert.segments[0].row_count == 1


def test_implausible_ts_recv_ms_is_refused_and_never_written(
    build: Callable[..., Harness],
) -> None:
    harness = build()
    before = _counter("error")

    assert harness.writer.write_batch([frame(BASE_MS + 2 * DAY_MS)]) == []

    assert _counter("error") == before + 1
    assert harness.store.objects == {}
    assert harness.insert.segments == []


def test_write_batch_writes_two_segments_and_starts_no_thread(
    build: Callable[..., Harness],
) -> None:
    harness = build()

    first = harness.writer.write_batch(batch(2))
    second = harness.writer.write_batch(batch(3, market_id="n"))

    assert len(first) == 1
    assert len(second) == 1
    assert first[0].row_count == 2
    assert second[0].row_count == 3
    assert first[0].object_key != second[0].object_key
    assert len(harness.store.objects) == 2
    assert len(harness.insert.segments) == 2
    assert harness.writer._thread is None


def test_the_same_batch_twice_is_one_object_and_one_row(build: Callable[..., Harness]) -> None:
    harness = build()
    before = _counter("ok")
    frames = batch(2)

    first = harness.writer.write_batch(frames)
    second = harness.writer.write_batch(frames)

    assert first[0].object_key == second[0].object_key
    assert list(harness.store.objects) == [first[0].object_key]
    assert len(harness.insert.segments) == 1
    assert _counter("ok") == before + 4


def test_identical_frames_produce_identical_parquet_bytes(
    build: Callable[..., Harness], tmp_path: Path
) -> None:
    first = build()
    second = build(bronze_spill_dir=tmp_path / "other-spill")
    frames = batch(4)

    left = first.writer.write_batch(frames)[0]
    right = second.writer.write_batch(frames)[0]

    assert left.sha256 == right.sha256
    assert first.store.objects[left.object_key] == second.store.objects[right.object_key]


def test_a_batch_spanning_midnight_is_split(build: Callable[..., Harness]) -> None:
    harness = build()
    midnight_ms = (BASE_MS // DAY_MS) * DAY_MS + DAY_MS

    segments = harness.writer.write_batch([frame(midnight_ms - 1), frame(midnight_ms)])

    assert len(segments) == 2
    assert segments[0].dt != segments[1].dt


def test_upload_failure_spills_the_file_and_its_sidecar(build: Callable[..., Harness]) -> None:
    harness = build()
    before = _counter("error")
    harness.store.fail_with = ObjectStoreError("store down")

    assert harness.writer.write_batch(batch(2)) == []

    assert _counter("error") == before + 2
    assert len(list(harness.pending.glob("*.parquet"))) == 1
    assert len(list(harness.pending.glob("*.json"))) == 1
    assert harness.insert.segments == []


def test_insert_failure_spills_the_sidecar_alone(build: Callable[..., Harness]) -> None:
    harness = build()
    harness.insert.fail_with = MissingPartitionError("raw_segment has no partition attached")

    assert harness.writer.write_batch(batch(2)) == []

    assert len(harness.store.objects) == 1
    assert len(list(harness.pending.glob("*.json"))) == 1
    assert list(harness.pending.glob("*.parquet")) == []


def test_the_spill_drains_when_the_store_recovers(build: Callable[..., Harness]) -> None:
    harness = build()
    harness.store.fail_with = ObjectStoreError("store down")
    assert harness.writer.write_batch(batch(2)) == []
    assert len(list(harness.pending.glob("*.parquet"))) == 1

    harness.store.fail_with = None
    before = _counter("ok")
    assert harness.writer.flush()

    assert len(harness.insert.segments) == 1
    assert harness.insert.segments[0].row_count == 2
    assert list(harness.pending.iterdir()) == []
    assert _counter("ok") == before + 2


def test_a_one_file_spill_budget_evicts_the_oldest(
    build: Callable[..., Harness], tmp_path: Path
) -> None:
    probe = build()
    probe.store.fail_with = ObjectStoreError("store down")
    probe.writer.write_batch(batch(3, market_id="a"))
    one_segment = sum(entry.stat().st_size for entry in probe.pending.iterdir())
    assert one_segment > 0

    harness = build(
        bronze_spill_dir=tmp_path / "bounded",
        spill_buffer_bytes=int(one_segment * 1.5),
    )
    harness.store.fail_with = ObjectStoreError("store down")
    before = _counter("dropped")

    harness.writer.write_batch(batch(3, market_id="a"))
    assert _counter("dropped") == before
    harness.writer.write_batch(batch(2, market_id="b"))

    assert _counter("dropped") == before + 3
    assert len(list(harness.pending.glob("*.json"))) == 1


def test_rehash_object_detects_a_corrupted_body(build: Callable[..., Harness]) -> None:
    harness = build()
    segment = harness.writer.write_batch(batch(2))[0]
    assert rehash_object(harness.store, segment.object_key) == segment.sha256

    harness.store.objects[segment.object_key] = b"corrupted"
    assert rehash_object(harness.store, segment.object_key) != segment.sha256


def test_close_drains_what_is_buffered(build: Callable[..., Harness]) -> None:
    harness = build()
    frames: Sequence[RawFrame] = batch(3)
    for item in frames:
        assert harness.writer.append(item)

    harness.writer.close()

    assert len(harness.insert.segments) == 1
    assert harness.insert.segments[0].row_count == 3
    assert hashlib.sha256(harness.store.objects[harness.insert.segments[0].object_key]).hexdigest()
