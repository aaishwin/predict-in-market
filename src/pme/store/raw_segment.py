from collections.abc import Mapping
from datetime import date
from typing import Any, Final, LiteralString

import psycopg
from psycopg.rows import dict_row

from pme.store.partitions import child_name, partition_start

TABLE: Final = "raw_segment"
COLUMNS: Final[LiteralString] = (
    "dt, venue, channel, sha256, object_key, byte_size, row_count, "
    "first_ts_ms, last_ts_ms, created_at"
)
_CHILD_ATTACHED: Final = (
    "WITH parent AS (SELECT c.oid, quote_ident(n.nspname) || '.' || quote_ident(%(child)s) "
    "AS child FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace "
    "WHERE c.oid = to_regclass(%(parent)s)) "
    "SELECT EXISTS (SELECT 1 FROM parent JOIN pg_inherits AS i ON i.inhparent = parent.oid "
    "JOIN pg_class AS rel ON rel.oid = i.inhrelid "
    "WHERE rel.oid = to_regclass(parent.child)) AS attached"
)
_INSERT: Final = (
    "INSERT INTO raw_segment (dt, venue, channel, sha256, object_key, byte_size, row_count, "
    "first_ts_ms, last_ts_ms) VALUES (%(dt)s, %(venue)s, %(channel)s, %(sha256)s, "
    "%(object_key)s, %(byte_size)s, %(row_count)s, %(first_ts_ms)s, %(last_ts_ms)s) "
    "ON CONFLICT (venue, channel, sha256, dt) DO NOTHING RETURNING 1"
)

_SELECT_ONE: Final[LiteralString] = (
    f"SELECT {COLUMNS} FROM raw_segment WHERE venue = %(venue)s AND channel = %(channel)s "
    f"AND sha256 = %(sha256)s AND dt = %(dt)s"
)

_SELECT_WINDOW: Final[LiteralString] = (
    f"SELECT {COLUMNS} FROM raw_segment WHERE dt >= %(start)s AND dt < %(end)s "
    f"ORDER BY dt, venue, channel, sha256"
)

_SELECT_CHANNEL: Final[LiteralString] = (
    f"SELECT {COLUMNS} FROM raw_segment WHERE venue = %(venue)s AND channel = %(channel)s "
    f"ORDER BY first_ts_ms NULLS FIRST, dt, sha256"
)

_REMEDY: Final = "python -m pme.store.partitions"


class MissingPartitionError(RuntimeError):
    pass


def missing(child: str, dt: date) -> MissingPartitionError:
    return MissingPartitionError(
        f"{TABLE} has no partition {child} attached for dt={dt.isoformat()}; "
        f"create it with `{_REMEDY}`. A writer never runs CREATE TABLE ... PARTITION OF: "
        f"it takes ACCESS EXCLUSIVE on the parent and stalls every concurrent insert."
    )


def query(
    conn: psycopg.Connection[Any], statement: LiteralString, params: Mapping[str, object]
) -> list[dict[str, Any]]:
    # pi-lens-ignore: python-sql-injection
    return conn.cursor(row_factory=dict_row).execute(statement, params).fetchall()


def child_attached(conn: psycopg.Connection[Any], *, child: str) -> bool:
    rows = query(conn, _CHILD_ATTACHED, {"child": child, "parent": TABLE})
    return bool(rows and rows[0]["attached"])


def insert_segment(
    conn: psycopg.Connection[Any],
    *,
    venue: str,
    channel: str,
    sha256: str,
    object_key: str,
    byte_size: int,
    row_count: int,
    dt: date,
    first_ts_ms: int | None = None,
    last_ts_ms: int | None = None,
) -> bool:
    child = child_name(TABLE, partition_start(TABLE, dt))
    if not child_attached(conn, child=child):
        raise missing(child, dt)
    params: dict[str, object] = {
        "dt": dt,
        "venue": venue,
        "channel": channel,
        "sha256": sha256,
        "object_key": object_key,
        "byte_size": byte_size,
        "row_count": row_count,
        "first_ts_ms": first_ts_ms,
        "last_ts_ms": last_ts_ms,
    }
    with conn.transaction():
        return bool(query(conn, _INSERT, params))


def segment_for(
    conn: psycopg.Connection[Any],
    *,
    venue: str,
    channel: str,
    sha256: str,
    dt: date,
) -> dict[str, object] | None:
    rows = query(
        conn, _SELECT_ONE, {"venue": venue, "channel": channel, "sha256": sha256, "dt": dt}
    )
    return rows[0] if rows else None


def segments_in_window(
    conn: psycopg.Connection[Any], *, start: date, end: date
) -> list[dict[str, object]]:
    return query(conn, _SELECT_WINDOW, {"start": start, "end": end})


def segments_for_channel(
    conn: psycopg.Connection[Any], *, venue: str, channel: str
) -> list[dict[str, Any]]:
    return query(conn, _SELECT_CHANNEL, {"venue": venue, "channel": channel})
