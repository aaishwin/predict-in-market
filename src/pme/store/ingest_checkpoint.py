from collections.abc import Mapping
from typing import Any, Final, LiteralString

import psycopg
from psycopg.rows import dict_row

TABLE: Final = "ingest_checkpoint"
COLUMNS: Final[LiteralString] = (
    "venue, endpoint, canonical_query, cursor, last_fingerprint, pages, updated_at_ms, "
    "completed_at_ms"
)

_SELECT: Final[LiteralString] = (
    f"SELECT {COLUMNS} FROM ingest_checkpoint WHERE venue = %(venue)s "
    "AND endpoint = %(endpoint)s AND canonical_query = %(canonical_query)s"
)

_SAVE: Final = (
    "INSERT INTO ingest_checkpoint (venue, endpoint, canonical_query, cursor, "
    "last_fingerprint, pages, updated_at_ms) "
    "VALUES (%(venue)s, %(endpoint)s, %(canonical_query)s, %(cursor)s, "
    "%(last_fingerprint)s, %(pages)s, %(updated_at_ms)s) "
    "ON CONFLICT (venue, endpoint, canonical_query) DO UPDATE SET "
    "cursor = EXCLUDED.cursor, last_fingerprint = EXCLUDED.last_fingerprint, "
    "pages = EXCLUDED.pages, updated_at_ms = EXCLUDED.updated_at_ms, completed_at_ms = NULL"
)

_COMPLETE: Final = (
    "INSERT INTO ingest_checkpoint (venue, endpoint, canonical_query, cursor, "
    "last_fingerprint, pages, updated_at_ms, completed_at_ms) "
    "VALUES (%(venue)s, %(endpoint)s, %(canonical_query)s, NULL, NULL, "
    "COALESCE(%(pages)s::bigint, 0), %(updated_at_ms)s, %(updated_at_ms)s) "
    "ON CONFLICT (venue, endpoint, canonical_query) DO UPDATE SET "
    "cursor = NULL, updated_at_ms = EXCLUDED.updated_at_ms, "
    "completed_at_ms = EXCLUDED.completed_at_ms, "
    "pages = COALESCE(%(pages)s::bigint, ingest_checkpoint.pages)"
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
    conn.cursor(row_factory=dict_row).execute(statement, params)


def validate_key(venue: str, endpoint: str) -> None:
    if not venue or not endpoint:
        raise ValueError("venue and endpoint must be non-empty")


def require_non_negative(**values: int) -> None:
    for field, value in values.items():
        if value < 0:
            raise ValueError(f"{field} must be >= 0, got {value}")


def load(
    conn: psycopg.Connection[Any], *, venue: str, endpoint: str, canonical_query: str
) -> dict[str, Any] | None:
    validate_key(venue, endpoint)
    rows = query(
        conn,
        _SELECT,
        {"venue": venue, "endpoint": endpoint, "canonical_query": canonical_query},
    )
    return rows[0] if rows else None


def save(
    conn: psycopg.Connection[Any],
    *,
    venue: str,
    endpoint: str,
    canonical_query: str,
    cursor: str | None,
    last_fingerprint: str | None,
    pages: int,
    updated_at_ms: int,
) -> None:
    validate_key(venue, endpoint)
    require_non_negative(pages=pages, updated_at_ms=updated_at_ms)
    params: dict[str, object] = {
        "venue": venue,
        "endpoint": endpoint,
        "canonical_query": canonical_query,
        "cursor": cursor,
        "last_fingerprint": last_fingerprint,
        "pages": pages,
        "updated_at_ms": updated_at_ms,
    }
    execute(conn, _SAVE, params)


def complete(
    conn: psycopg.Connection[Any],
    *,
    venue: str,
    endpoint: str,
    canonical_query: str,
    updated_at_ms: int,
    pages: int | None = None,
) -> None:
    validate_key(venue, endpoint)
    require_non_negative(updated_at_ms=updated_at_ms)
    if pages is not None:
        require_non_negative(pages=pages)
    params: dict[str, object] = {
        "venue": venue,
        "endpoint": endpoint,
        "canonical_query": canonical_query,
        "updated_at_ms": updated_at_ms,
        "pages": pages,
    }
    execute(conn, _COMPLETE, params)
