"""Silver normalization runner: bronze discovery pages to market versions and dead letters.

`run` scans every `raw_segment` row on the markets channel once and writes the latest record
per market. `replay` re-runs one batch of pending dead letters from their stored objects.
Both are jobs, not pollers: bronze stays the system of record and every run is re-runnable.
A validation refusal is deterministic and never retried; object-store and database failures
retry through `RetryPolicy` and fail the command when the budget is spent.
"""

import argparse
import hashlib
import io
import json
import logging
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Protocol, TypeVar

import polars as pl
import psycopg

from pme.bronze.object_store import ObjectStore, ObjectStoreError, ObstoreStore
from pme.contracts import DeadLetterReason
from pme.normalize import kalshi, polymarket
from pme.normalize.validate import DeadLetter, NormalizedMarket
from pme.platform.metrics import contract_validation_failures_total, dlq_depth
from pme.platform.retry import RetryPolicy
from pme.store.dead_letter import depth, dlq_object_key, mark_replayed, pending, write_dead_letter
from pme.store.market_version import VersionWrite, write_market_version
from pme.store.raw_segment import segments_for_channel

if TYPE_CHECKING:
    from pme.platform.settings import Settings

_log = logging.getLogger(__name__)

_T = TypeVar("_T")

MARKETS_CHANNEL: Final = "rest_markets"
REPLAY_BATCH: Final = 1000
DEFAULT_RETRY: Final = RetryPolicy()


class Normalizer(Protocol):
    """One venue's page decoder and record normalizer."""

    @property
    def VENUE(self) -> str: ...

    def decode_page(self, body: bytes) -> tuple[Mapping[str, Any], ...] | DeadLetter: ...

    def normalize_market(
        self, record: Mapping[str, Any], *, ts_recv_ms: int
    ) -> NormalizedMarket | DeadLetter: ...


NORMALIZERS: Final[Mapping[str, Normalizer]] = {
    kalshi.VENUE: kalshi,
    polymarket.VENUE: polymarket,
}


@dataclass(frozen=True)
class Provenance:
    """Where a payload came from: its venue, its bronze segment and its receive time."""

    venue: str
    bronze_object_key: str | None
    ts_recv_ms: int


@dataclass(frozen=True)
class LatestMarket:
    provenance: Provenance
    normalized: NormalizedMarket
    record: Mapping[str, Any]


@dataclass(frozen=True)
class DeadLetterWrite:
    provenance: Provenance
    object_bytes: bytes
    venue_market_id: str | None
    reason: DeadLetterReason
    detail: str


@dataclass(frozen=True)
class VenueCounts:
    normalized: int
    dead_lettered: int


def with_retry(
    operation: Callable[[], _T],
    *,
    retry: RetryPolicy,
    sleep: Callable[[float], None] = time.sleep,
) -> _T:
    """Run one infrastructure step, retrying object-store and database errors only."""
    delays = retry.schedule()
    for attempt, delay in enumerate(delays, start=1):
        try:
            return operation()
        except (ObjectStoreError, psycopg.Error) as exc:
            _log.warning(
                "normalize.retry",
                extra={"attempt": attempt, "delay_s": delay, "error": type(exc).__name__},
            )
            sleep(delay)
    return operation()


def put_object(store: ObjectStore, key: str, data: bytes, *, retry: RetryPolicy) -> None:
    """Copy the refused bytes to the object store under `key`, before any row is written."""
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "payload"
        path.write_bytes(data)
        with_retry(partial(store.put, key, path), retry=retry)


def canonical_bytes(record: Mapping[str, Any]) -> bytes:
    """The record's canonical JSON bytes, which are also its dead-letter object payload."""
    text = json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return text.encode("utf-8")


def decode_record(object_bytes: bytes) -> Mapping[str, Any] | None:
    """Decode a stored dead-letter object as a JSON market record, None when it is not one."""
    try:
        decoded: object = json.loads(object_bytes.decode("utf-8"))
    except (ValueError, RecursionError):
        return None
    return decoded if isinstance(decoded, Mapping) else None


def identity_unresolved_detail(market_id: str, venue_market_id: str) -> str:
    return (
        f"market_id {market_id} (venue_market_id {venue_market_id}) has no market row: "
        "identity has not created the canonical market, so no version can be written"
    )


def refuse(
    conn: psycopg.Connection[Any],
    store: ObjectStore,
    refusal: DeadLetterWrite,
    *,
    settings: "Settings",
    retry: RetryPolicy,
) -> None:
    """Copy the refused bytes to the DLQ prefix, then upsert the dead-letter row."""
    provenance = refusal.provenance
    payload_sha256 = hashlib.sha256(refusal.object_bytes).hexdigest()
    object_key = dlq_object_key(settings.dlq_prefix, provenance.venue, payload_sha256)
    put_object(store, object_key, refusal.object_bytes, retry=retry)
    write_row = partial(
        write_dead_letter,
        conn,
        venue=provenance.venue,
        payload_sha256=payload_sha256,
        venue_market_id=refusal.venue_market_id,
        reason=refusal.reason,
        detail=refusal.detail,
        object_key=object_key,
        bronze_object_key=provenance.bronze_object_key,
        ts_recv_ms=provenance.ts_recv_ms,
    )
    with_retry(write_row, retry=retry)
    contract_validation_failures_total.labels(
        venue=provenance.venue, reason_code=refusal.reason.value
    ).inc()


def write_version(
    conn: psycopg.Connection[Any],
    *,
    normalized: NormalizedMarket,
    ts_recv_ms: int,
    retry: RetryPolicy,
) -> VersionWrite:
    """Write one normalized market's version; only infrastructure failures are retried."""
    return with_retry(
        partial(
            write_market_version,
            conn,
            market_id=normalized.market_id,
            version=normalized.version,
            claim_hash=normalized.claim_hash,
            clause_hash=normalized.clause_hash,
            ts_recv_ms=ts_recv_ms,
        ),
        retry=retry,
    )


def scan_venue(
    conn: psycopg.Connection[Any],
    store: ObjectStore,
    *,
    venue: str,
    normalizer: Normalizer,
    settings: "Settings",
    retry: RetryPolicy,
) -> tuple[dict[str, LatestMarket], int]:
    """Refuse bad bronze records; return the latest good record per market and the refusals."""
    segments = with_retry(
        partial(segments_for_channel, conn, venue=venue, channel=MARKETS_CHANNEL), retry=retry
    )
    latest: dict[str, LatestMarket] = {}
    dead_lettered = 0
    for segment in segments:
        bronze_object_key = str(segment["object_key"])
        raw = with_retry(partial(store.get, bronze_object_key), retry=retry)
        frame = pl.read_parquet(io.BytesIO(raw)).select("ts_recv_ms", "payload")
        for row in frame.sort("ts_recv_ms", maintain_order=True).iter_rows(named=True):
            ts_recv_ms = int(row["ts_recv_ms"])
            provenance = Provenance(venue, bronze_object_key, ts_recv_ms)
            payload = bytes(row["payload"])
            decoded = normalizer.decode_page(payload)
            if isinstance(decoded, DeadLetter):
                refuse(
                    conn,
                    store,
                    DeadLetterWrite(
                        provenance=provenance,
                        object_bytes=payload,
                        venue_market_id=None,
                        reason=decoded.reason,
                        detail=decoded.detail,
                    ),
                    settings=settings,
                    retry=retry,
                )
                dead_lettered += 1
                continue
            for record in decoded:
                outcome = normalizer.normalize_market(record, ts_recv_ms=ts_recv_ms)
                if isinstance(outcome, DeadLetter):
                    refuse(
                        conn,
                        store,
                        DeadLetterWrite(
                            provenance=provenance,
                            object_bytes=canonical_bytes(record),
                            venue_market_id=outcome.venue_market_id,
                            reason=outcome.reason,
                            detail=outcome.detail,
                        ),
                        settings=settings,
                        retry=retry,
                    )
                    dead_lettered += 1
                    continue
                known = latest.get(outcome.market_id)
                if known is None or ts_recv_ms >= known.provenance.ts_recv_ms:
                    latest[outcome.market_id] = LatestMarket(provenance, outcome, record)
    return latest, dead_lettered


def run_venue(
    conn: psycopg.Connection[Any],
    store: ObjectStore,
    *,
    venue: str,
    normalizer: Normalizer,
    settings: "Settings",
    retry: RetryPolicy,
) -> VenueCounts:
    latest, dead_lettered = scan_venue(
        conn, store, venue=venue, normalizer=normalizer, settings=settings, retry=retry
    )
    normalized = 0
    for market_id in sorted(latest):
        item = latest[market_id]
        written = write_version(
            conn, normalized=item.normalized, ts_recv_ms=item.provenance.ts_recv_ms, retry=retry
        )
        if written is not VersionWrite.IDENTITY_UNRESOLVED:
            normalized += 1
            continue
        refuse(
            conn,
            store,
            DeadLetterWrite(
                provenance=item.provenance,
                object_bytes=canonical_bytes(item.record),
                venue_market_id=item.normalized.venue_market_id,
                reason=DeadLetterReason.IDENTITY_UNRESOLVED,
                detail=identity_unresolved_detail(market_id, item.normalized.venue_market_id),
            ),
            settings=settings,
            retry=retry,
        )
        dead_lettered += 1
    return VenueCounts(normalized=normalized, dead_lettered=dead_lettered)


def run(
    conn: psycopg.Connection[Any],
    store: ObjectStore,
    *,
    settings: "Settings",
    retry: RetryPolicy = DEFAULT_RETRY,
) -> None:
    """Normalize every bronze markets segment once; the latest record per market wins."""
    for venue, normalizer in NORMALIZERS.items():
        counts = run_venue(
            conn, store, venue=venue, normalizer=normalizer, settings=settings, retry=retry
        )
        dlq_depth.labels(venue=venue).set(
            with_retry(partial(depth, conn, venue=venue), retry=retry)
        )
        _log.info(
            "normalize.run.finished",
            extra={
                "venue": venue,
                "normalized": counts.normalized,
                "dead_lettered": counts.dead_lettered,
            },
        )


def replay_page(
    conn: psycopg.Connection[Any],
    store: ObjectStore,
    object_bytes: bytes,
    *,
    provenance: Provenance,
    normalizer: Normalizer,
    payload_sha256: str,
    settings: "Settings",
    retry: RetryPolicy,
) -> bool:
    """Replay a page-level dead letter: normalize each record, then mark the page replayed."""
    decoded = normalizer.decode_page(object_bytes)
    if isinstance(decoded, DeadLetter):
        refuse(
            conn,
            store,
            DeadLetterWrite(
                provenance=provenance,
                object_bytes=object_bytes,
                venue_market_id=None,
                reason=decoded.reason,
                detail=decoded.detail,
            ),
            settings=settings,
            retry=retry,
        )
        return False
    for record in decoded:
        outcome = normalizer.normalize_market(record, ts_recv_ms=provenance.ts_recv_ms)
        if isinstance(outcome, DeadLetter):
            refuse(
                conn,
                store,
                DeadLetterWrite(
                    provenance=provenance,
                    object_bytes=canonical_bytes(record),
                    venue_market_id=outcome.venue_market_id,
                    reason=outcome.reason,
                    detail=outcome.detail,
                ),
                settings=settings,
                retry=retry,
            )
            continue
        written = write_version(
            conn, normalized=outcome, ts_recv_ms=provenance.ts_recv_ms, retry=retry
        )
        if written is VersionWrite.IDENTITY_UNRESOLVED:
            refuse(
                conn,
                store,
                DeadLetterWrite(
                    provenance=provenance,
                    object_bytes=canonical_bytes(record),
                    venue_market_id=outcome.venue_market_id,
                    reason=DeadLetterReason.IDENTITY_UNRESOLVED,
                    detail=identity_unresolved_detail(outcome.market_id, outcome.venue_market_id),
                ),
                settings=settings,
                retry=retry,
            )
    with_retry(
        partial(mark_replayed, conn, venue=provenance.venue, payload_sha256=payload_sha256),
        retry=retry,
    )
    return True


def replay_row(
    conn: psycopg.Connection[Any],
    store: ObjectStore,
    row: Mapping[str, Any],
    *,
    normalizer: Normalizer,
    settings: "Settings",
    retry: RetryPolicy,
) -> bool:
    """Replay one pending dead letter; True when it normalized and was marked replayed."""
    provenance = Provenance(
        venue=str(row["venue"]),
        bronze_object_key=row["bronze_object_key"],
        ts_recv_ms=int(row["ts_recv_ms"]),
    )
    payload_sha256 = str(row["payload_sha256"])
    object_bytes = with_retry(partial(store.get, str(row["object_key"])), retry=retry)
    if row["reason"] == DeadLetterReason.PAGE_NOT_DECODABLE.value:
        return replay_page(
            conn,
            store,
            object_bytes,
            provenance=provenance,
            normalizer=normalizer,
            payload_sha256=payload_sha256,
            settings=settings,
            retry=retry,
        )
    record = decode_record(object_bytes)
    if record is None:
        refuse(
            conn,
            store,
            DeadLetterWrite(
                provenance=provenance,
                object_bytes=object_bytes,
                venue_market_id=row["venue_market_id"],
                reason=DeadLetterReason.WRONG_FIELD_TYPE,
                detail="stored dead-letter object is not a JSON market record",
            ),
            settings=settings,
            retry=retry,
        )
        return False
    outcome = normalizer.normalize_market(record, ts_recv_ms=provenance.ts_recv_ms)
    if isinstance(outcome, DeadLetter):
        refuse(
            conn,
            store,
            DeadLetterWrite(
                provenance=provenance,
                object_bytes=object_bytes,
                venue_market_id=outcome.venue_market_id,
                reason=outcome.reason,
                detail=outcome.detail,
            ),
            settings=settings,
            retry=retry,
        )
        return False
    written = write_version(conn, normalized=outcome, ts_recv_ms=provenance.ts_recv_ms, retry=retry)
    if written is VersionWrite.IDENTITY_UNRESOLVED:
        refuse(
            conn,
            store,
            DeadLetterWrite(
                provenance=provenance,
                object_bytes=object_bytes,
                venue_market_id=outcome.venue_market_id,
                reason=DeadLetterReason.IDENTITY_UNRESOLVED,
                detail=identity_unresolved_detail(outcome.market_id, outcome.venue_market_id),
            ),
            settings=settings,
            retry=retry,
        )
        return False
    with_retry(
        partial(mark_replayed, conn, venue=provenance.venue, payload_sha256=payload_sha256),
        retry=retry,
    )
    return True


def replay(
    conn: psycopg.Connection[Any],
    store: ObjectStore,
    *,
    settings: "Settings",
    retry: RetryPolicy = DEFAULT_RETRY,
) -> None:
    """Re-run one pending dead-letter batch; refusals stay pending, the rest are replayed."""
    rows = with_retry(partial(pending, conn, limit=REPLAY_BATCH), retry=retry)
    replayed = 0
    dead_lettered = 0
    for row in rows:
        venue = str(row["venue"])
        normalizer = NORMALIZERS.get(venue)
        if normalizer is None:
            _log.warning("normalize.replay.unknown_venue", extra={"venue": venue[:64]})
            continue
        if replay_row(conn, store, row, normalizer=normalizer, settings=settings, retry=retry):
            replayed += 1
        else:
            dead_lettered += 1
    for venue in NORMALIZERS:
        dlq_depth.labels(venue=venue).set(
            with_retry(partial(depth, conn, venue=venue), retry=retry)
        )
    _log.info(
        "normalize.replay.finished",
        extra={"rows": len(rows), "replayed": replayed, "dead_lettered": dead_lettered},
    )


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m pme.normalize.runner",
        description="Normalize bronze discovery pages into market versions, or replay a DLQ batch.",
    )
    subcommands = parser.add_subparsers(dest="command", required=True)
    subcommands.add_parser("run", help="normalize every bronze markets segment once")
    subcommands.add_parser("replay", help="re-run one pending dead-letter batch")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    from pme.platform.logging import configure_logging
    from pme.platform.settings import settings

    configure_logging(settings.log_level)
    command = {"run": run, "replay": replay}[str(args.command)]
    try:
        with psycopg.connect(settings.postgres_dsn, autocommit=True) as conn:
            command(conn, ObstoreStore(settings), settings=settings)
    except (ObjectStoreError, psycopg.Error):
        _log.exception("normalize.command.failed", extra={"command": str(args.command)})
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
