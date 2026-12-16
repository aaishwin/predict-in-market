import re
from collections.abc import Mapping
from typing import Any, Final, LiteralString

import psycopg
from psycopg.rows import dict_row

from pme.contracts.normalize import DeadLetterReason

_VENUE: Final[re.Pattern[str]] = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
_SHA256_HEX: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")

_UPSERT: Final = (
    "INSERT INTO dead_letter (venue, payload_sha256, venue_market_id, reason, detail, "
    "object_key, bronze_object_key, ts_recv_ms) "
    "VALUES (%(venue)s, %(payload_sha256)s, %(venue_market_id)s, %(reason)s, %(detail)s, "
    "%(object_key)s, %(bronze_object_key)s, %(ts_recv_ms)s) "
    "ON CONFLICT (venue, payload_sha256) DO UPDATE SET "
    "venue_market_id = EXCLUDED.venue_market_id, reason = EXCLUDED.reason, "
    "detail = EXCLUDED.detail, object_key = EXCLUDED.object_key, "
    "bronze_object_key = EXCLUDED.bronze_object_key, ts_recv_ms = EXCLUDED.ts_recv_ms, "
    "replayed_at = NULL, updated_at = now()"
)
_MARK_REPLAYED: Final = (
    "UPDATE dead_letter SET replayed_at = now(), updated_at = now() "
    "WHERE venue = %(venue)s AND payload_sha256 = %(payload_sha256)s "
    "AND replayed_at IS NULL RETURNING 1"
)
_PENDING_COLUMNS: Final[LiteralString] = (
    "venue, payload_sha256, venue_market_id, reason, detail, object_key, "
    "bronze_object_key, ts_recv_ms"
)
_SELECT_PENDING: Final[LiteralString] = (
    f"SELECT {_PENDING_COLUMNS} FROM dead_letter WHERE replayed_at IS NULL "
    "ORDER BY created_at, venue, payload_sha256 LIMIT %(limit)s"
)
_DEPTH: Final = (
    "SELECT count(*) AS depth FROM dead_letter WHERE venue = %(venue)s AND replayed_at IS NULL"
)


def query(
    conn: psycopg.Connection[Any], statement: LiteralString, params: Mapping[str, object]
) -> list[dict[str, Any]]:
    # pi-lens-ignore: python-sql-injection
    return conn.cursor(row_factory=dict_row).execute(statement, params).fetchall()


def execute(
    conn: psycopg.Connection[Any], statement: LiteralString, params: Mapping[str, object]
) -> None:
    # pi-lens-ignore: python-sql-injection
    conn.cursor().execute(statement, params)


def checked_prefix(prefix: str) -> str:
    if (
        not prefix
        or prefix != prefix.strip()
        or prefix.startswith("/")
        or prefix.endswith("/")
        or "//" in prefix
        or ".." in prefix
    ):
        raise ValueError(
            f"prefix {prefix!r} must be non-empty with no leading or trailing '/', "
            "no empty segment and no '..'"
        )
    return prefix


def dlq_object_key(prefix: str, venue: str, payload_sha256: str) -> str:
    """Build the object key for one refused payload, rejecting unsafe path parts."""
    root = checked_prefix(prefix)
    if _VENUE.fullmatch(venue) is None:
        raise ValueError(f"venue {venue!r} must match ^[a-z0-9][a-z0-9_-]{{0,63}}$")
    if _SHA256_HEX.fullmatch(payload_sha256) is None:
        raise ValueError(
            f"payload_sha256 must be 64 lowercase hex characters, got {payload_sha256!r}"
        )
    return f"{root}/venue={venue}/sha256={payload_sha256}.json"


def write_dead_letter(
    conn: psycopg.Connection[Any],
    *,
    venue: str,
    payload_sha256: str,
    venue_market_id: str | None,
    reason: DeadLetterReason,
    detail: str,
    object_key: str,
    bronze_object_key: str | None,
    ts_recv_ms: int,
) -> None:
    """Upsert one refused payload; a re-refusal clears `replayed_at` to requeue it."""
    params: dict[str, object] = {
        "venue": venue,
        "payload_sha256": payload_sha256,
        "venue_market_id": venue_market_id,
        "reason": reason.value,
        "detail": detail,
        "object_key": object_key,
        "bronze_object_key": bronze_object_key,
        "ts_recv_ms": ts_recv_ms,
    }
    with conn.transaction():
        execute(conn, _UPSERT, params)


def mark_replayed(conn: psycopg.Connection[Any], *, venue: str, payload_sha256: str) -> bool:
    """Mark a pending row replayed; False when it is absent or already replayed."""
    params: dict[str, object] = {"venue": venue, "payload_sha256": payload_sha256}
    with conn.transaction():
        return bool(query(conn, _MARK_REPLAYED, params))


def pending(conn: psycopg.Connection[Any], *, limit: int) -> list[dict[str, Any]]:
    """Unreplayed dead letters, oldest first."""
    if limit < 1:
        raise ValueError(f"limit must be >= 1, got {limit}")
    return query(conn, _SELECT_PENDING, {"limit": limit})


def depth(conn: psycopg.Connection[Any], *, venue: str) -> int:
    """Count the unreplayed dead letters for one venue."""
    rows = query(conn, _DEPTH, {"venue": venue})
    return int(rows[0]["depth"])
