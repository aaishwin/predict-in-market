"""`raw_segment` reads and writes for the Bronze writer (plan Phase 5, tasks 9-10).

One row per flushed Parquet object: `(venue, channel, sha256, dt)` identifies the bytes, and
`object_key`/`byte_size` say where they are and how big they are. Four facts this module
owns, so no caller restates them:

* **The writer never creates a partition** (Decision 14, 15). A mid-flush
  `CREATE TABLE ... PARTITION OF` takes `ACCESS EXCLUSIVE` on the parent, which queues every
  concurrent `INSERT` behind it for the length of the DDL. Children are a deploy step
  (`python -m pme.store.partitions`), so a missing child is a named error with that exact
  remedy in its message, raised *before* the insert is attempted.
* **A duplicate insert is not an error** (Decision 13). `ON CONFLICT (venue, channel,
  sha256, dt) DO NOTHING` and a `False` return: the frame is already durable, so the caller
  reports `ok`. The stored row is never updated — the first insert's `object_key`,
  `byte_size` and `row_count` describe the object that is actually in bronze.
* **A read never raises `MissingPartitionError`.** An absent child means an absent row, so
  `segment_for` returns `None` and `segments_in_window` omits it. Only a write fails closed.
* **`dt` is the partition key, so every predicate here is on it.** A range or equality
  predicate on `dt` prunes at plan time: `EXPLAIN` lists only the children overlapping the
  range, never the parent.

The child name comes from `pme.store.partitions` (`child_name(partition_start(dt))`), never
hand-built, and the pre-check resolves it *qualified* — the child in the parent's own schema
— because the search path a connection happens to carry is not a property of this table.
`pme.store` sits below `pme.bronze` in `.importlinter`, so this module takes plain keyword
arguments and imports nothing from the writer.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date
from typing import Any, Final, LiteralString

import psycopg
from psycopg.rows import dict_row

from pme.store.partitions import child_name, partition_start

# The parent this module owns. Not read from `PARTITIONED` because the column list below is
# already written against this one table; a second caller means a second module.
TABLE: Final = "raw_segment"

# Table order, so the mapping a caller gets back cannot drift from the DDL silently.
COLUMNS: Final[LiteralString] = (
    "dt, venue, channel, sha256, object_key, byte_size, row_count, "
    "first_ts_ms, last_ts_ms, created_at"
)

# Is the child attached *to this parent*? `to_regclass` alone would accept a plain table
# squatting on the child's name, which is the failure `create_partition_sql` declines
# `IF NOT EXISTS` for: the insert would then fail with "no partition of relation ... found
# for row" and be counted as an error instead of naming the remedy. The qualified name is
# built from the parent's own namespace, so it resolves the same way the `INSERT` does
# whatever the search path is. A database with no `raw_segment` parent at all also reports
# false, and the remedy in the message is still the migration that creates it.
_CHILD_ATTACHED: Final = """
WITH parent AS (
    SELECT c.oid, quote_ident(n.nspname) || '.' || quote_ident(%(child)s) AS child
      FROM pg_class AS c
      JOIN pg_namespace AS n ON n.oid = c.relnamespace
     WHERE c.oid = to_regclass(%(parent)s)
)
SELECT EXISTS (
    SELECT 1
      FROM parent
      JOIN pg_inherits AS i ON i.inhparent = parent.oid
      JOIN pg_class AS rel ON rel.oid = i.inhrelid
     WHERE rel.oid = to_regclass(parent.child)
) AS attached
"""

# `DO NOTHING` and not `DO UPDATE`: bronze is immutable, and the first row describes the
# object that was actually written. `RETURNING 1` is the inserted/duplicate signal.
_INSERT: Final = """
INSERT INTO raw_segment
       (dt, venue, channel, sha256, object_key, byte_size, row_count, first_ts_ms, last_ts_ms)
VALUES (%(dt)s, %(venue)s, %(channel)s, %(sha256)s, %(object_key)s, %(byte_size)s,
        %(row_count)s, %(first_ts_ms)s, %(last_ts_ms)s)
ON CONFLICT (venue, channel, sha256, dt) DO NOTHING
RETURNING 1
"""

_SELECT_ONE: Final[LiteralString] = (
    f"SELECT {COLUMNS} FROM raw_segment WHERE venue = %(venue)s AND channel = %(channel)s "
    f"AND sha256 = %(sha256)s AND dt = %(dt)s"
)

# Half-open on `dt`, so a child whose lower bound is exactly `end` is not read at all.
# The `ORDER BY` is total over the unique key, so paging over this list cannot reorder.
_SELECT_WINDOW: Final[LiteralString] = (
    f"SELECT {COLUMNS} FROM raw_segment WHERE dt >= %(start)s AND dt < %(end)s "
    f"ORDER BY dt, venue, channel, sha256"
)

_REMEDY: Final = "python -m pme.store.partitions"


class MissingPartitionError(RuntimeError):
    """The `raw_segment` child for a row's `dt` is not attached, so the row has nowhere to go.

    Raised before the insert, never by a read. The message carries the missing child and the
    command that creates it, because the writer must not run partition DDL itself.
    """


def _missing(child: str, dt: date) -> MissingPartitionError:
    return MissingPartitionError(
        f"{TABLE} has no partition {child} attached for dt={dt.isoformat()}; "
        f"create it with `{_REMEDY}`. A writer never runs CREATE TABLE ... PARTITION OF: "
        f"it takes ACCESS EXCLUSIVE on the parent and stalls every concurrent insert."
    )


def _query(
    conn: psycopg.Connection[Any], statement: LiteralString, params: Mapping[str, object]
) -> list[dict[str, Any]]:
    """One executed-statement chokepoint, so the lint note lives here and not at four call sites.

    Every statement above is a module constant with `%(name)s` placeholders: no caller value
    reaches SQL text, an identifier position, or an `ORDER BY`, and the values bind as
    parameters. The `pi-lens-ignore` below records exactly that, since the rule cannot see
    across the constants.
    """
    # pi-lens-ignore: python-sql-injection
    return conn.cursor(row_factory=dict_row).execute(statement, params).fetchall()


def _child_attached(conn: psycopg.Connection[Any], *, child: str) -> bool:
    rows = _query(conn, _CHILD_ATTACHED, {"child": child, "parent": TABLE})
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
    """Record one flushed object. `True` when inserted, `False` when it was already there.

    `MissingPartitionError` when the child for `dt` is not attached, checked before the
    statement runs so the caller gets the remedy instead of `23514` from PostgreSQL.

    The insert runs in a savepoint when the caller already has a transaction open (psycopg
    nests `conn.transaction()` as `SAVEPOINT`), so a rejected row cannot leave the caller's
    transaction aborted; nothing here commits or rolls back work this function did not start.

    The pre-check and the insert are two statements, so a concurrent
    `partition_maintenance` could drop the child between them. That window is one statement
    wide and the outcome is PostgreSQL's own `23514`, not a silent write.
    """
    child = child_name(TABLE, partition_start(TABLE, dt))
    if not _child_attached(conn, child=child):
        raise _missing(child, dt)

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
        inserted = _query(conn, _INSERT, params)
    return bool(inserted)


def segment_for(
    conn: psycopg.Connection[Any],
    *,
    venue: str,
    channel: str,
    sha256: str,
    dt: date,
) -> dict[str, object] | None:
    """One row as a mapping, or `None`. An absent child is an absent row, never an error."""
    rows = _query(
        conn, _SELECT_ONE, {"venue": venue, "channel": channel, "sha256": sha256, "dt": dt}
    )
    return rows[0] if rows else None


def segments_in_window(
    conn: psycopg.Connection[Any], *, start: date, end: date
) -> list[dict[str, object]]:
    """Rows with `start <= dt < end`, ordered `(dt, venue, channel, sha256)`.

    One statement over the parent: the `dt` predicate is on the partition key, so the
    planner prunes and `EXPLAIN` lists only the children overlapping `[start, end)` — the
    children outside the range are not scanned, and no index is needed for the range itself.
    """
    return _query(conn, _SELECT_WINDOW, {"start": start, "end": end})
