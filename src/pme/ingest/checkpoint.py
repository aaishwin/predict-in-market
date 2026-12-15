"""Cursor checkpoints and pipeline_check run records for the ingest pollers."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol

import psycopg

from pme.contracts.enums import PipelineMode
from pme.platform.clock import Clock
from pme.store import ingest_checkpoint, pipeline_check
from pme.store.partitions import MaintenanceResult, partition_maintenance

if TYPE_CHECKING:
    from pme.ingest.poller import Walk

CheckpointAction = Literal["complete", "reset", "keep"]

MAX_RUN_STAMP_ATTEMPTS: Final = 1000


@dataclass(frozen=True)
class CheckpointState:
    cursor: str | None
    last_fingerprint: str | None
    pages: int
    completed_at_ms: int | None


class WalkJournal(Protocol):
    def load(self, walk: "Walk") -> CheckpointState | None: ...

    def save_page(
        self,
        walk: "Walk",
        *,
        cursor: str | None,
        last_fingerprint: str | None,
        pages: int,
        updated_at_ms: int,
    ) -> None: ...

    def finish(
        self,
        walk: "Walk",
        *,
        status: str,
        items_seen: int,
        observed_at_ms: int,
        mode: PipelineMode,
        degraded_reason: str | None,
        checkpoint: CheckpointAction,
        write_baseline: bool,
        pages: int | None = None,
    ) -> None: ...


def prepare(conn: psycopg.Connection[Any], clock: Clock) -> MaintenanceResult:
    return partition_maintenance(conn, now=datetime.fromtimestamp(clock.now_s(), UTC).date())


def claim_run_stamp(observed_at_ms: int, append: Callable[[int], bool]) -> int:
    # pipeline_check is unique on (check_name, partition_key, observed_at_ms), so a second run
    # in the same millisecond lands on the first run's key and append_run returns False.
    for offset in range(MAX_RUN_STAMP_ATTEMPTS):
        stamp = observed_at_ms + offset
        if append(stamp):
            return stamp
    raise RuntimeError(
        f"pipeline_check: no free observed_at_ms within {MAX_RUN_STAMP_ATTEMPTS} ms of "
        f"{observed_at_ms}"
    )


class PostgresJournal:
    # The connection is expected to be autocommit: partition_maintenance needs an idle one,
    # and save_page and finish each open their own transaction on top of it.
    def __init__(self, conn: psycopg.Connection[Any]) -> None:
        self._conn = conn

    def load(self, walk: "Walk") -> CheckpointState | None:
        row = ingest_checkpoint.load(
            self._conn,
            venue=walk.venue,
            endpoint=walk.endpoint,
            canonical_query=walk.canonical_query,
        )
        if row is None:
            return None
        return CheckpointState(
            cursor=row["cursor"],
            last_fingerprint=row["last_fingerprint"],
            pages=int(row["pages"]),
            completed_at_ms=row["completed_at_ms"],
        )

    def save_page(
        self,
        walk: "Walk",
        *,
        cursor: str | None,
        last_fingerprint: str | None,
        pages: int,
        updated_at_ms: int,
    ) -> None:
        with self._conn.transaction():
            ingest_checkpoint.save(
                self._conn,
                venue=walk.venue,
                endpoint=walk.endpoint,
                canonical_query=walk.canonical_query,
                cursor=cursor,
                last_fingerprint=last_fingerprint,
                pages=pages,
                updated_at_ms=updated_at_ms,
            )

    def finish(
        self,
        walk: "Walk",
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
        with self._conn.transaction():
            if checkpoint != "keep":
                ingest_checkpoint.complete(
                    self._conn,
                    venue=walk.venue,
                    endpoint=walk.endpoint,
                    canonical_query=walk.canonical_query,
                    updated_at_ms=observed_at_ms,
                    pages=pages,
                )
            stamp = claim_run_stamp(
                observed_at_ms,
                lambda candidate: pipeline_check.append_run(
                    self._conn,
                    check_name=walk.check_name,
                    partition_key=walk.partition_key,
                    observed_at_ms=candidate,
                    status=status,
                    items_seen=items_seen,
                    mode=mode,
                    last_success_ms=candidate if status == "OK" else None,
                    degraded_reason=degraded_reason,
                ),
            )
            # After the run row: the run copies the previous baseline, then the walk sets
            # the new one for the next run to compare against.
            if write_baseline and items_seen > 0:
                pipeline_check.record_baseline(
                    self._conn,
                    check_name=walk.check_name,
                    partition_key=walk.partition_key,
                    observed_at_ms=stamp,
                    items_expected=items_seen,
                    mode=mode,
                    status=status,
                    last_success_ms=stamp if status == "OK" else None,
                )
