from __future__ import annotations

import hashlib
import itertools
import logging
import os
import shutil
import tempfile
import threading
import time
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol

import obstore
import psycopg
from obstore.store import S3Store

from pme.bronze.layout import dt_hour, object_key
from pme.bronze.segment import (
    RawFrame,
    Segment,
    frames_to_frame,
    is_plausible_ts_recv_ms,
    segment_ts_bounds,
    sidecar_from_json,
    sidecar_json,
)
from pme.platform.clock import Clock, SystemClock
from pme.platform.metrics import (
    bronze_buffer_depth,
    bronze_spill_bytes,
    bronze_write_failures_total,
    bronze_writes_total,
)
from pme.platform.retry import RetryPolicy
from pme.store.raw_segment import MissingPartitionError, insert_segment

if TYPE_CHECKING:
    from obstore.store import ClientConfig

    from pme.platform.settings import Settings

_log = logging.getLogger(__name__)

_FRAME_OVERHEAD_BYTES: Final = 128

_TICK_MAX_S: Final = 0.5
_TICK_DIVISOR: Final = 10.0

_HASH_CHUNK_BYTES: Final = 1024 * 1024

_STAGING_DIRNAME: Final = "staging"
_PENDING_DIRNAME: Final = "pending"

_PROBE_DATE: Final = date(1970, 1, 1)
_PROBE_SHA256: Final = "0" * 64

Outcome = Literal["ok", "error", "dropped"]


class ObjectStoreError(RuntimeError):
    pass


class ObjectStore(Protocol):
    def put(self, key: str, path: Path) -> None: ...

    def head(self, key: str) -> int | None: ...

    def get(self, key: str) -> bytes: ...


class SegmentInserter(Protocol):
    def __call__(self, segment: Segment) -> bool: ...


class ObstoreStore:
    def __init__(self, settings: Settings) -> None:
        client_options: ClientConfig = {}
        if settings.s3_endpoint_url.startswith("http://"):
            client_options["allow_http"] = True
        self._store = S3Store(
            settings.s3_bucket,
            endpoint=settings.s3_endpoint_url,
            region=settings.s3_region,
            access_key_id=settings.s3_access_key_id,
            secret_access_key=settings.s3_secret_access_key.get_secret_value(),
            virtual_hosted_style_request=False,
            checksum_algorithm="sha256",
            client_options=client_options,
        )

    def put(self, key: str, path: Path) -> None:
        try:
            obstore.put(self._store, key, path, mode="overwrite")
        except obstore.exceptions.BaseError as exc:
            raise ObjectStoreError(f"put {key}: {exc}") from exc

    def head(self, key: str) -> int | None:
        try:
            meta = obstore.head(self._store, key)
        except (FileNotFoundError, obstore.exceptions.NotFoundError):
            return None
        except obstore.exceptions.BaseError as exc:
            raise ObjectStoreError(f"head {key}: {exc}") from exc
        return int(meta["size"])

    def get(self, key: str) -> bytes:
        try:
            return bytes(obstore.get(self._store, key).bytes())
        except (FileNotFoundError, obstore.exceptions.NotFoundError) as exc:
            raise ObjectStoreError(f"get {key}: missing") from exc
        except obstore.exceptions.BaseError as exc:
            raise ObjectStoreError(f"get {key}: {exc}") from exc


def rehash_object(store: ObjectStore, key: str) -> str:
    return hashlib.sha256(store.get(key)).hexdigest()


class PsycopgSegmentInserter:
    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._conn: psycopg.Connection[Any] | None = None

    def __call__(self, segment: Segment) -> bool:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self._dsn, autocommit=True)
        return insert_segment(
            self._conn,
            venue=segment.venue,
            channel=segment.channel,
            sha256=segment.sha256,
            object_key=segment.object_key,
            byte_size=segment.byte_size,
            row_count=segment.row_count,
            dt=segment.dt,
            first_ts_ms=segment.first_ts_ms,
            last_ts_ms=segment.last_ts_ms,
        )


def _frame_bytes(frame: RawFrame) -> int:
    return (
        len(frame.payload) + len(frame.market_id) + len(frame.clock_value) + _FRAME_OVERHEAD_BYTES
    )


def _partition_of(frame: RawFrame) -> tuple[date, int, int]:
    dt, hour = dt_hour(frame.ts_recv_ms)
    return (dt, hour, frame.conn_epoch)


def _split_by_partition(frames: Sequence[RawFrame]) -> list[list[RawFrame]]:
    return [list(run) for _, run in itertools.groupby(frames, key=_partition_of)]


def _count(outcome: Outcome, frames: int) -> None:
    bronze_writes_total.labels(outcome=outcome).inc(frames)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(_HASH_CHUNK_BYTES), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _validate_names(*, prefix: str, venue: str, channel: str) -> None:
    object_key(
        prefix=prefix,
        venue=venue,
        channel=channel,
        dt=_PROBE_DATE,
        hour=0,
        epoch=0,
        sha256_hex=_PROBE_SHA256,
    )


@dataclass
class _Run:
    partition: tuple[date, int, int]
    frames: list[RawFrame] = field(default_factory=list)
    nbytes: int = 0


class BronzeWriter:
    def __init__(
        self,
        *,
        venue: str,
        channel: str,
        settings: Settings,
        store: ObjectStore | None = None,
        insert: SegmentInserter | None = None,
        clock: Clock | None = None,
        retry: RetryPolicy | None = None,
    ) -> None:
        _validate_names(prefix=settings.s3_prefix, venue=venue, channel=channel)
        self._venue = venue
        self._channel = channel
        self._prefix = settings.s3_prefix
        self._rotate_bytes = settings.bronze_rotate_bytes
        self._rotate_seconds = settings.bronze_rotate_seconds
        self._buffer_bytes = settings.bronze_buffer_bytes
        self._spill_buffer_bytes = settings.spill_buffer_bytes
        self._spill_dir = settings.bronze_spill_dir
        self._staging = self._spill_dir / _STAGING_DIRNAME
        self._pending_dir = self._spill_dir / _PENDING_DIRNAME

        self._store: ObjectStore = store if store is not None else ObstoreStore(settings)
        self._insert: SegmentInserter = (
            insert if insert is not None else PsycopgSegmentInserter(settings.postgres_dsn)
        )
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._retry = retry if retry is not None else RetryPolicy()

        self._lock = threading.Lock()
        self._runs: deque[_Run] = deque()
        self._bytes = 0
        self._buffered = 0
        self._batch_started: float | None = None

        self._flush_lock = threading.Lock()
        self._start_lock = threading.Lock()
        self._wake = threading.Event()
        self._closed = False
        self._thread: threading.Thread | None = None
        self._tick_s = min(_TICK_MAX_S, self._rotate_seconds / _TICK_DIVISOR)

        self._spill_ready = False
        self._spill_budget = 0
        self._pending_bytes = 0

    def append(self, frame: RawFrame) -> bool:
        if self._thread is None:
            self.start()
        size = _frame_bytes(frame)
        partition = _partition_of(frame)
        accepted = False
        with self._lock:
            if not self._closed and (not self._bytes or self._bytes + size <= self._buffer_bytes):
                if self._runs and self._runs[-1].partition == partition:
                    run = self._runs[-1]
                else:
                    run = _Run(partition=partition)
                    self._runs.append(run)
                run.frames.append(frame)
                run.nbytes += size
                self._bytes += size
                self._buffered += 1
                if self._batch_started is None:
                    self._batch_started = self._clock.monotonic_s()
                bronze_buffer_depth.set(self._buffered)
                accepted = True
        if not accepted:
            _count("dropped", 1)
        return accepted

    def start(self) -> None:
        with self._start_lock:
            if self._thread is not None or self._closed:
                return
            thread = threading.Thread(
                target=self._run,
                name=f"bronze-writer-{self._venue}-{self._channel}",
                daemon=False,
            )
            self._thread = thread
            thread.start()

    def flush(self, timeout_s: float = 60.0) -> bool:
        if not self._flush_lock.acquire(timeout=timeout_s):
            return False
        try:
            self._drain(force=True)
            try:
                self._drain_spill()
            except Exception:
                _log.exception(
                    "bronze.flush.spill_failed",
                    extra={"venue": self._venue, "channel": self._channel},
                )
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

    def __enter__(self) -> BronzeWriter:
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
        segments: list[Segment] = []
        with self._flush_lock:
            self._ensure_spill()
            for run in _split_by_partition(frames):
                segment = self._persist(run)
                if segment is not None:
                    segments.append(segment)
        return segments

    def _run(self) -> None:
        with self._flush_lock:
            try:
                self._ensure_spill()
                self._drain_spill()
            except Exception:
                _log.exception(
                    "bronze.drainer.start_failed",
                    extra={"venue": self._venue, "channel": self._channel},
                )
        while True:
            self._wake.wait(self._tick_s)
            self._wake.clear()
            closing = self._closed
            with self._flush_lock:
                try:
                    self._ensure_spill()
                    self._drain(force=closing)
                    self._drain_spill()
                except Exception:
                    _log.exception(
                        "bronze.drainer.failed",
                        extra={"venue": self._venue, "channel": self._channel},
                    )
            if closing:
                return

    def _drain(self, *, force: bool) -> None:
        while True:
            frames = self._take_run(force=force)
            if not frames:
                return
            try:
                self._persist(frames)
            except Exception:
                _log.exception(
                    "bronze.segment.failed",
                    extra={
                        "venue": self._venue,
                        "channel": self._channel,
                        "rows": len(frames),
                    },
                )
                _count("dropped", len(frames))

    def _take_run(self, *, force: bool) -> list[RawFrame]:
        with self._lock:
            if not self._runs:
                return []
            if not force and len(self._runs) == 1:
                started = (
                    self._batch_started
                    if self._batch_started is not None
                    else self._clock.monotonic_s()
                )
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

    def _persist(self, frames: Sequence[RawFrame]) -> Segment | None:
        self._ensure_spill()
        now_s = self._clock.now_s()
        plausible = [frame for frame in frames if is_plausible_ts_recv_ms(frame.ts_recv_ms, now_s)]
        refused = len(frames) - len(plausible)
        if refused:
            _log.error(
                "bronze.ts_recv_ms.refused",
                extra={"venue": self._venue, "channel": self._channel, "rows": refused},
            )
            _count("error", refused)
        if not plausible:
            return None

        dt, hour, epoch = _partition_of(plausible[0])
        try:
            staged = self._stage_parquet(plausible)
        except OSError:
            _log.exception(
                "bronze.segment.stage_failed",
                extra={"venue": self._venue, "channel": self._channel, "rows": len(plausible)},
            )
            _count("dropped", len(plausible))
            return None
        try:
            byte_size = staged.stat().st_size
            digest = _sha256_file(staged)
            key = object_key(
                prefix=self._prefix,
                venue=self._venue,
                channel=self._channel,
                dt=dt,
                hour=hour,
                epoch=epoch,
                sha256_hex=digest,
            )
            first_ts_ms, last_ts_ms = segment_ts_bounds(plausible)
            segment = Segment(
                venue=self._venue,
                channel=self._channel,
                dt=dt,
                hour=hour,
                epoch=epoch,
                sha256=digest,
                object_key=key,
                byte_size=byte_size,
                row_count=len(plausible),
                first_ts_ms=first_ts_ms,
                last_ts_ms=last_ts_ms,
            )
            sidecar = staged.with_suffix(".json")
            sidecar.write_text(sidecar_json(segment), encoding="utf-8")
        except OSError:
            _log.exception(
                "bronze.segment.staging_failed",
                extra={"venue": self._venue, "channel": self._channel, "rows": len(plausible)},
            )
            self._discard(staged)
            _count("dropped", len(plausible))
            return None

        if not self._upload(staged, segment):
            if self._spill(segment, parquet=staged, sidecar=sidecar):
                _count("error", segment.row_count)
            else:
                self._discard(staged, sidecar)
            return None
        if not self._record(segment):
            if self._spill(segment, parquet=None, sidecar=sidecar):
                _count("error", segment.row_count)
            self._discard(staged)
            return None

        self._discard(staged, sidecar)
        _count("ok", segment.row_count)
        return segment

    def _discard(self, *paths: Path) -> None:
        for path in paths:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                _log.warning("bronze.staging.cleanup_failed", extra={"path": str(path)})

    def _stage_parquet(self, frames: Sequence[RawFrame]) -> Path:
        handle, name = tempfile.mkstemp(dir=self._staging, suffix=".parquet")
        os.close(handle)
        path = Path(name)
        frames_to_frame(frames).write_parquet(path)
        return path

    def _upload(self, path: Path, segment: Segment) -> bool:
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
                _log.warning(
                    "bronze.upload.failed",
                    extra={
                        "venue": self._venue,
                        "channel": self._channel,
                        "object_key": segment.object_key,
                        "attempt": attempt + 1,
                        "error": str(exc),
                    },
                )
                if attempt + 1 >= self._retry.max_attempts:
                    return False
                time.sleep(delays[attempt])
        return False

    def _record(self, segment: Segment) -> bool:
        try:
            self._insert(segment)
        except MissingPartitionError:
            _log.error(
                "bronze.raw_segment.missing_partition",
                extra={"object_key": segment.object_key, "dt": segment.dt.isoformat()},
            )
            return False
        except Exception:
            _log.exception(
                "bronze.raw_segment.insert_failed",
                extra={"object_key": segment.object_key, "rows": segment.row_count},
            )
            return False
        return True

    def _ensure_spill(self) -> None:
        if self._spill_ready:
            return
        self._staging.mkdir(parents=True, exist_ok=True)
        self._pending_dir.mkdir(parents=True, exist_ok=True)
        free = shutil.disk_usage(self._spill_dir).free
        self._spill_budget = min(self._spill_buffer_bytes, int(0.5 * free))
        self._pending_bytes = sum(
            entry.stat().st_size for entry in self._pending_dir.iterdir() if entry.is_file()
        )
        self._spill_ready = True
        self._enforce_spill_budget()
        bronze_spill_bytes.set(self._pending_bytes)

    def _spill(self, segment: Segment, *, parquet: Path | None, sidecar: Path) -> bool:
        moved: Path | None = None
        try:
            added = 0
            if parquet is not None:
                moved = self._pending_dir / f"{segment.sha256}.parquet"
                os.replace(parquet, moved)
                added += moved.stat().st_size
            target_sidecar = self._pending_dir / f"{segment.sha256}.json"
            os.replace(sidecar, target_sidecar)
            added += target_sidecar.stat().st_size
        except OSError:
            _log.exception(
                "bronze.spill.failed",
                extra={"object_key": segment.object_key, "rows": segment.row_count},
            )
            if moved is not None:
                self._discard(moved)
            _count("dropped", segment.row_count)
            return False
        self._pending_bytes += added
        self._enforce_spill_budget()
        return True

    def _enforce_spill_budget(self) -> None:
        pending = self._pending_oldest_first()
        index = 0
        while self._pending_bytes > self._spill_budget:
            if index >= len(pending):
                pending = self._pending_oldest_first()
                index = 0
                if not pending:
                    self._pending_bytes = 0
                    break
            self._evict(pending[index])
            index += 1
        bronze_spill_bytes.set(self._pending_bytes)

    def _pending_oldest_first(self) -> list[Path]:
        try:
            entries = [entry for entry in self._pending_dir.glob("*.json") if entry.is_file()]
        except OSError:
            return []
        return sorted(entries, key=lambda entry: (entry.stat().st_mtime_ns, entry.name))

    def _evict(self, sidecar: Path) -> None:
        rows = 0
        try:
            rows = sidecar_from_json(sidecar.read_text(encoding="utf-8")).row_count
        except (OSError, ValueError):
            _log.exception("bronze.spill.unreadable", extra={"sidecar": sidecar.name})
        removed = 0
        for path in (sidecar, sidecar.with_suffix(".parquet")):
            try:
                if path.exists():
                    removed += path.stat().st_size
                    path.unlink()
            except OSError:
                _log.exception("bronze.spill.evict_failed", extra={"sidecar": sidecar.name})
        self._pending_bytes -= removed
        _log.error(
            "bronze.spill.evicted",
            extra={"sidecar": sidecar.name, "rows": rows, "spill_bytes": self._pending_bytes},
        )
        _count("dropped", rows)

    def _drain_spill(self) -> None:
        self._ensure_spill()
        for sidecar in self._pending_oldest_first():
            try:
                segment = sidecar_from_json(sidecar.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                _log.exception("bronze.spill.unreadable", extra={"sidecar": sidecar.name})
                self._evict(sidecar)
                continue
            parquet = sidecar.with_suffix(".parquet")
            if parquet.exists() and not self._upload(parquet, segment):
                return
            if not self._record(segment):
                return
            removed = 0
            for path in (parquet, sidecar):
                try:
                    if path.exists():
                        removed += path.stat().st_size
                        path.unlink()
                except OSError:
                    _log.exception("bronze.spill.drain_failed", extra={"sidecar": sidecar.name})
                    return
            self._pending_bytes -= removed
            bronze_spill_bytes.set(self._pending_bytes)
            _count("ok", segment.row_count)
