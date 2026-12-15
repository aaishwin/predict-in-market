import hashlib
import logging
import os
import shutil
import tempfile
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from pme.bronze.metrics import count
from pme.bronze.segment import RawFrame, Segment, frames_to_frame, sidecar_from_json
from pme.platform.metrics import bronze_spill_bytes

_log = logging.getLogger(__name__)


def sha256_file(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def read_sidecar(sidecar: Path) -> Segment | None:
    try:
        return sidecar_from_json(sidecar.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        _log.exception("bronze.spill.unreadable", extra={"sidecar": sidecar.name})
        return None


def unlink_pending(path: Path, sidecar: Path, event: str) -> int | None:
    try:
        size = path.stat().st_size if path.exists() else 0
        path.unlink(missing_ok=True)
        return size
    except OSError:
        _log.exception(event, extra={"sidecar": sidecar.name})
        return None


@dataclass
class SpillArea:
    spill_dir: Path
    buffer_bytes: int
    ready: bool = False
    budget: int = 0
    pending_bytes: int = 0
    staging: Path = field(init=False)
    pending: Path = field(init=False)

    def __post_init__(self) -> None:
        self.staging = self.spill_dir / "staging"
        self.pending = self.spill_dir / "pending"

    def ensure(self) -> None:
        if self.ready:
            return
        self.staging.mkdir(parents=True, exist_ok=True)
        self.pending.mkdir(parents=True, exist_ok=True)
        free = shutil.disk_usage(self.spill_dir).free
        self.budget = min(self.buffer_bytes, int(0.5 * free))
        self.pending_bytes = sum(
            entry.stat().st_size for entry in self.pending.iterdir() if entry.is_file()
        )
        self.ready = True
        self.enforce_budget()
        bronze_spill_bytes.set(self.pending_bytes)

    def stage(self, frames: Sequence[RawFrame]) -> Path:
        handle, name = tempfile.mkstemp(dir=self.staging, suffix=".parquet")
        os.close(handle)
        path = Path(name)
        frames_to_frame(frames).write_parquet(path)
        return path

    def discard(self, *paths: Path) -> None:
        for path in paths:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                _log.warning("bronze.staging.cleanup_failed", extra={"path": str(path)})

    def spill(self, segment: Segment, *, parquet: Path | None, sidecar: Path) -> bool:
        moved: Path | None = None
        try:
            added = 0
            if parquet is not None:
                moved = self.pending / f"{segment.sha256}.parquet"
                os.replace(parquet, moved)
                added += moved.stat().st_size
            target_sidecar = self.pending / f"{segment.sha256}.json"
            os.replace(sidecar, target_sidecar)
            added += target_sidecar.stat().st_size
        except OSError:
            extra = {"object_key": segment.object_key, "rows": segment.row_count}
            _log.exception("bronze.spill.failed", extra=extra)
            if moved is not None:
                self.discard(moved)
            count("dropped", segment.row_count)
            return False
        self.pending_bytes += added
        self.enforce_budget()
        return True

    def enforce_budget(self) -> None:
        while self.pending_bytes > self.budget:
            pending = self.pending_oldest_first()
            if not pending:
                self.pending_bytes = 0
                break
            evicted = False
            for path in pending:
                if self.pending_bytes <= self.budget:
                    break
                evicted = self.evict(path) or evicted
            if not evicted:
                break
        bronze_spill_bytes.set(self.pending_bytes)

    def pending_oldest_first(self) -> list[Path]:
        try:
            entries = [entry for entry in self.pending.glob("*.json") if entry.is_file()]
        except OSError:
            return []
        return sorted(entries, key=lambda entry: (entry.stat().st_mtime_ns, entry.name))

    def evict(self, sidecar: Path) -> bool:
        segment = read_sidecar(sidecar)
        rows = 0 if segment is None else segment.row_count
        removed = 0
        for path in (sidecar, sidecar.with_suffix(".parquet")):
            removed += unlink_pending(path, sidecar, "bronze.spill.evict_failed") or 0
        self.pending_bytes -= removed
        _log.error(
            "bronze.spill.evicted",
            extra={"sidecar": sidecar.name, "rows": rows, "spill_bytes": self.pending_bytes},
        )
        count("dropped", rows)
        return removed > 0

    def drain(
        self,
        upload: Callable[[Path, Segment], bool],
        record: Callable[[Segment], bool],
    ) -> None:
        self.ensure()
        for sidecar in self.pending_oldest_first():
            segment = read_sidecar(sidecar)
            if segment is None:
                self.evict(sidecar)
                continue
            parquet = sidecar.with_suffix(".parquet")
            if parquet.exists() and not upload(parquet, segment):
                return
            if not record(segment):
                return
            removed = 0
            for path in (parquet, sidecar):
                size = unlink_pending(path, sidecar, "bronze.spill.drain_failed")
                if size is None:
                    return
                removed += size
            self.pending_bytes -= removed
            bronze_spill_bytes.set(self.pending_bytes)
            count("ok", segment.row_count)
