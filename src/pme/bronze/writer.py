import functools
import logging
import threading
import time
from collections import deque
from collections.abc import Sequence
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Final

from pme.bronze import segment as segment_mod
from pme.bronze.layout import object_key, validate_names
from pme.bronze.metrics import count
from pme.bronze.object_store import (
    ObjectStore,
    ObjectStoreError,
    ObstoreStore,
    PsycopgSegmentInserter,
    SegmentInserter,
    rehash_object,
)
from pme.bronze.segment import RawFrame, Run, Segment, is_plausible_ts_recv_ms
from pme.bronze.spill import SpillArea, sha256_file
from pme.platform.clock import Clock, SystemClock
from pme.platform.metrics import bronze_buffer_depth, bronze_write_failures_total
from pme.platform.retry import RetryPolicy
from pme.store.raw_segment import MissingPartitionError

if TYPE_CHECKING:
    from pme.platform.settings import Settings

__all__ = ["BronzeWriter", "ObjectStoreError", "ObstoreStore", "rehash_object"]

_log = logging.getLogger(__name__)

_TICK_MAX_S: Final = 0.5
_TICK_DIVISOR: Final = 10.0


class BronzeWriter:
    def __init__(
        self,
        *,
        venue: str,
        channel: str,
        settings: "Settings",
        store: ObjectStore | None = None,
        insert: SegmentInserter | None = None,
        clock: Clock | None = None,
        retry: RetryPolicy | None = None,
    ) -> None:
        validate_names(prefix=settings.s3_prefix, venue=venue, channel=channel)
        self._venue = venue
        self._channel = channel
        self._extra: dict[str, object] = {"venue": venue, "channel": channel}
        self._prefix = settings.s3_prefix
        self._object_key = functools.partial(
            object_key, prefix=self._prefix, venue=self._venue, channel=self._channel
        )
        self._rotate_bytes = settings.bronze_rotate_bytes
        self._rotate_seconds = settings.bronze_rotate_seconds
        self._buffer_bytes = settings.bronze_buffer_bytes
        self._spill_area = SpillArea(settings.bronze_spill_dir, settings.spill_buffer_bytes)
        self._store: ObjectStore = store if store is not None else ObstoreStore(settings)
        self._insert: SegmentInserter = (
            insert if insert is not None else PsycopgSegmentInserter(settings.postgres_dsn)
        )
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._retry = retry if retry is not None else RetryPolicy()
        self._lock = threading.Lock()
        self._runs: deque[Run] = deque()
        self._bytes = 0
        self._buffered = 0
        self._batch_started: float | None = None
        self._flush_lock = threading.Lock()
        self._start_lock = threading.Lock()
        self._wake = threading.Event()
        self._closed = False
        self._thread: threading.Thread | None = None
        self._tick_s = min(_TICK_MAX_S, self._rotate_seconds / _TICK_DIVISOR)

    def append(self, frame: RawFrame) -> bool:
        if self._thread is None:
            self.start()
        size = segment_mod.frame_bytes(frame)
        partition = segment_mod.partition_of(frame)
        with self._lock:
            if self._closed or (self._bytes and self._bytes + size > self._buffer_bytes):
                count("dropped", 1)
                return False
            if not self._runs or self._runs[-1].partition != partition:
                self._runs.append(Run(partition=partition))
            run = self._runs[-1]
            run.frames.append(frame)
            run.nbytes += size
            self._bytes += size
            self._buffered += 1
            if self._batch_started is None:
                self._batch_started = self._clock.monotonic_s()
            bronze_buffer_depth.set(self._buffered)
            return True

    def start(self) -> None:
        with self._start_lock:
            if self._thread is not None or self._closed:
                return
            thread = threading.Thread(
                target=self.run,
                name=f"bronze-writer-{self._venue}-{self._channel}",
                daemon=False,
            )
            self._thread = thread
            thread.start()

    def flush(self, timeout_s: float = 60.0) -> bool:
        if not self._flush_lock.acquire(timeout=timeout_s):
            return False
        try:
            self.drain(force=True)
            try:
                self._spill_area.drain(self.upload, self.record)
            except Exception:
                _log.exception("bronze.flush.spill_failed", extra=self._extra)
        finally:
            self._flush_lock.release()
        return True

    def close(self, timeout_s: float = 30.0) -> None:
        self._closed = True
        self._wake.set()
        thread = self._thread
        if thread is None:
            self.flush(timeout_s=timeout_s)
            return
        thread.join(timeout=timeout_s)
        if not thread.is_alive():
            self.flush(timeout_s=timeout_s)

    def __enter__(self) -> "BronzeWriter":
        self.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def write_batch(self, frames: Sequence[RawFrame]) -> list[Segment]:
        with self._flush_lock:
            self._spill_area.ensure()
            self._spill_area.drain(self.upload, self.record)
            written = [self.persist(run) for run in segment_mod.split_by_partition(frames)]
        return [segment for segment in written if segment is not None]

    def run(self) -> None:
        with self._flush_lock:
            try:
                self._spill_area.drain(self.upload, self.record)
            except Exception:
                _log.exception("bronze.drainer.start_failed", extra=self._extra)
        while True:
            self._wake.wait(self._tick_s)
            self._wake.clear()
            closing = self._closed
            with self._flush_lock:
                try:
                    self.drain(force=closing)
                    self._spill_area.drain(self.upload, self.record)
                except Exception:
                    _log.exception("bronze.drainer.failed", extra=self._extra)
            if closing:
                return

    def drain(self, *, force: bool) -> None:
        while True:
            frames = self.take_run(force=force)
            if not frames:
                return
            try:
                self.persist(frames)
            except Exception:
                _log.exception("bronze.segment.failed", extra={**self._extra, "rows": len(frames)})
                count("dropped", len(frames))

    def take_run(self, *, force: bool) -> list[RawFrame]:
        with self._lock:
            if not self._runs:
                return []
            if not force and len(self._runs) == 1:
                if (started := self._batch_started) is None:
                    started = self._clock.monotonic_s()
                elapsed = self._clock.monotonic_s() - started
                if self._bytes < self._rotate_bytes and elapsed < self._rotate_seconds:
                    return []
            run = self._runs.popleft()
            self._bytes -= run.nbytes
            self._buffered -= len(run.frames)
            if not self._runs:
                self._batch_started = None
            depth = self._buffered
        bronze_buffer_depth.set(depth)
        return run.frames

    def persist(self, frames: Sequence[RawFrame]) -> Segment | None:
        self._spill_area.ensure()
        now_s = self._clock.now_s()
        plausible = [item for item in frames if is_plausible_ts_recv_ms(item.ts_recv_ms, now_s)]
        rows = len(plausible)
        refused = len(frames) - rows
        if refused:
            _log.error("bronze.ts_recv_ms.refused", extra={**self._extra, "rows": refused})
            count("error", refused)
        if not rows:
            return None
        dt, hour, epoch = segment_mod.partition_of(plausible[0])
        try:
            staged = self._spill_area.stage(plausible)
        except OSError:
            _log.exception("bronze.segment.stage_failed", extra={**self._extra, "rows": rows})
            count("dropped", rows)
            return None
        try:
            digest = sha256_file(staged)
            first_ts_ms, last_ts_ms = segment_mod.segment_ts_bounds(plausible)
            segment = Segment(
                venue=self._venue,
                channel=self._channel,
                dt=dt,
                hour=hour,
                epoch=epoch,
                sha256=digest,
                object_key=self._object_key(dt=dt, hour=hour, epoch=epoch, sha256_hex=digest),
                byte_size=staged.stat().st_size,
                row_count=rows,
                first_ts_ms=first_ts_ms,
                last_ts_ms=last_ts_ms,
            )
            sidecar = staged.with_suffix(".json")
            sidecar.write_text(segment_mod.sidecar_json(segment), encoding="utf-8")
        except OSError:
            _log.exception("bronze.segment.staging_failed", extra={**self._extra, "rows": rows})
            self._spill_area.discard(staged, staged.with_suffix(".json"))
            count("dropped", rows)
            return None
        if not self.upload(staged, segment):
            if self._spill_area.spill(segment, parquet=staged, sidecar=sidecar):
                count("error", rows)
            else:
                self._spill_area.discard(staged, sidecar)
            return None
        if not self.record(segment):
            if self._spill_area.spill(segment, parquet=None, sidecar=sidecar):
                count("error", rows)
            self._spill_area.discard(staged, sidecar)
            return None
        self._spill_area.discard(staged, sidecar)
        count("ok", rows)
        return segment

    def upload(self, path: Path, segment: Segment) -> bool:
        delays = self._retry.schedule()
        for attempt in range(self._retry.max_attempts):
            try:
                self._store.put(segment.object_key, path)
                size = self._store.head(segment.object_key)
                if size != segment.byte_size:
                    raise ObjectStoreError(
                        f"head({segment.object_key}) reports {size} bytes, put {segment.byte_size}"
                    )
                return True
            except (ObjectStoreError, OSError) as exc:
                bronze_write_failures_total.inc()
                extra = {**self._extra, "object_key": segment.object_key, "attempt": attempt + 1}
                extra["error"] = str(exc)
                _log.warning("bronze.upload.failed", extra=extra)
                if attempt + 1 >= self._retry.max_attempts:
                    return False
                time.sleep(delays[attempt])
        return False

    def record(self, segment: Segment) -> bool:
        try:
            self._insert(segment)
        except MissingPartitionError:
            missing = {"object_key": segment.object_key, "dt": segment.dt.isoformat()}
            _log.error("bronze.raw_segment.missing_partition", extra=missing)
            return False
        except Exception:
            failure = {"object_key": segment.object_key, "rows": segment.row_count}
            _log.exception("bronze.raw_segment.insert_failed", extra=failure)
            return False
        return True
