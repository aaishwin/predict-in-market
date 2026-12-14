"""`raw_segment` writer path: idempotency, partition refusal, reads (plan Tasks 9-10).

Every case runs against the session's scratch database (`tests/store/conftest.py`), built by
`alembic upgrade head`, and calls `partition_maintenance(conn, now=today)` first — the same
step the deploy runs — before it inserts anything. That is the only supported way to get a
child: the writer refuses to create one (Decision 14, 15).

Marked `integration` as well as `postgres` because `tests/conftest.py` skips on the
`integration` keyword alone; without it a machine with no server would error in the fixture
instead of skipping.

Each case writes its own `venue`/`channel`, so cases sharing the session database cannot
collide, and every `sha256` is a distinct 64-character lowercase hex string.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import psycopg
import pytest

from pme.store.partitions import child_name, partition_maintenance, partition_start
from pme.store.raw_segment import (
    MissingPartitionError,
    insert_segment,
    segment_for,
    segments_in_window,
)

# `integration` is what `tests/conftest.py` skips on when 5432 is down; `postgres` narrows
# the gate so a database case is never skipped for a missing Redis.
pytestmark = [pytest.mark.integration, pytest.mark.postgres]

# Ten years out: `partition_maintenance` only creates through the next child, and no other
# case in this suite plans a window that far ahead, so this `dt` has no child by construction.
NO_CHILD_DT = date(2100, 1, 15)

SHA_A = "a" * 64
SHA_B = "b" * 64


@pytest.fixture
def conn(scratch_db: Any) -> Any:
    """A connection whose `raw_segment` children exist for today, as the deploy leaves them."""
    with scratch_db.connection() as connection:
        partition_maintenance(connection, now=date.today())
        yield connection


def _segment(**overrides: Any) -> dict[str, Any]:
    """One valid `insert_segment` call, overridable per case."""
    kwargs: dict[str, Any] = {
        "venue": "kalshi",
        "channel": "orderbook_delta",
        "sha256": SHA_A,
        "object_key": "bronze/venue=kalshi/channel=orderbook_delta/part-a.parquet",
        "byte_size": 1024,
        "row_count": 10,
        "dt": date.today(),
        "first_ts_ms": 1_772_400_000_000,
        "last_ts_ms": 1_772_400_060_000,
    }
    kwargs.update(overrides)
    return kwargs


def _rows_for(
    conn: psycopg.Connection[Any], dt: date, *, venue: str, sha256: str | None = None
) -> list[tuple[Any, ...]]:
    """Raw rows for one `dt`, so a case can prove what the parent holds without the module."""
    rows = conn.execute(
        "SELECT object_key, byte_size, row_count, first_ts_ms, last_ts_ms FROM raw_segment "
        "WHERE dt = %(dt)s AND venue = %(venue)s "
        "AND (%(sha256)s::text IS NULL OR sha256 = %(sha256)s)",
        {"dt": dt, "venue": venue, "sha256": sha256},
    ).fetchall()
    return list(rows)


def test_the_child_for_today_exists_after_maintenance(conn: psycopg.Connection[Any]) -> None:
    """The precondition every other case relies on, asserted rather than assumed."""
    child = child_name("raw_segment", partition_start("raw_segment", date.today()))
    found = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (child,)).fetchone()
    assert found is not None
    assert found[0] is True, f"{child} is missing after partition_maintenance"


def test_two_identical_inserts_leave_one_row_and_the_first_values(
    conn: psycopg.Connection[Any],
) -> None:
    """Decision 13: the second insert is `False`, and it never rewrites the stored row."""
    first = _segment(venue="dup", sha256=SHA_A, byte_size=1024, row_count=10)
    assert insert_segment(conn, **first) is True

    # Same key, different payload: an `ON CONFLICT DO UPDATE` would overwrite these.
    second = _segment(venue="dup", sha256=SHA_A, byte_size=4096, row_count=99)
    assert insert_segment(conn, **second) is False

    rows = _rows_for(conn, first["dt"], venue="dup", sha256=SHA_A)
    assert len(rows) == 1
    object_key, byte_size, row_count, _, _ = rows[0]
    assert object_key == first["object_key"]
    assert (byte_size, row_count) == (1024, 10)


def test_timestamps_round_trip_including_absent_ones(conn: psycopg.Connection[Any]) -> None:
    """`first_ts_ms`/`last_ts_ms` are nullable and come back unchanged, `None` included."""
    with_times = _segment(venue="times", sha256=SHA_A)
    without_times = _segment(
        venue="times", sha256=SHA_B, first_ts_ms=None, last_ts_ms=None, row_count=0
    )
    assert insert_segment(conn, **with_times) is True
    assert insert_segment(conn, **without_times) is True

    stored = segment_for(
        conn,
        venue="times",
        channel=with_times["channel"],
        sha256=SHA_A,
        dt=with_times["dt"],
    )
    assert stored is not None
    assert (stored["first_ts_ms"], stored["last_ts_ms"]) == (1_772_400_000_000, 1_772_400_060_000)
    assert stored["byte_size"] == 1024
    assert stored["row_count"] == 10

    today = date.today()
    absent = segment_for(
        conn, venue="times", channel=without_times["channel"], sha256=SHA_B, dt=today
    )
    assert absent is not None
    assert absent["first_ts_ms"] is None
    assert absent["last_ts_ms"] is None
    assert absent["dt"] == today
    assert absent["created_at"] is not None


def test_a_dt_with_no_child_raises_and_writes_nothing(conn: psycopg.Connection[Any]) -> None:
    """Decision 15: fail closed with the remedy named, never `CREATE TABLE ... PARTITION OF`."""
    child = child_name("raw_segment", partition_start("raw_segment", NO_CHILD_DT))
    payload = _segment(venue="nochild", sha256=SHA_A, dt=NO_CHILD_DT)

    with pytest.raises(MissingPartitionError) as raised:
        insert_segment(conn, **payload)

    message = str(raised.value)
    assert child in message
    assert "python -m pme.store.partitions" in message
    assert NO_CHILD_DT.isoformat() in message
    # Zero rows, and the connection is still usable: the refusal happened before the insert.
    assert _rows_for(conn, NO_CHILD_DT, venue="nochild") == []
    assert conn.execute("SELECT 1").fetchone() == (1,)


def test_segment_for_is_none_across_a_missing_child(conn: psycopg.Connection[Any]) -> None:
    """A read treats an absent child as an absent row; it must not raise."""
    assert (
        segment_for(conn, venue="nochild", channel="orderbook_delta", sha256=SHA_A, dt=NO_CHILD_DT)
        is None
    )


def test_segments_in_window_is_half_open(conn: psycopg.Connection[Any]) -> None:
    """`[start, end)` in, everything outside out — including the row on `end` itself."""
    today = date.today()
    start = partition_start("raw_segment", today)
    inside = _segment(venue="window", sha256=SHA_A, dt=start)
    on_end = _segment(venue="window", sha256=SHA_B, dt=start + timedelta(days=1))
    assert insert_segment(conn, **inside) is True
    assert insert_segment(conn, **on_end) is True

    window = segments_in_window(conn, start=start, end=start + timedelta(days=1))
    assert [row["sha256"] for row in window if row["venue"] == "window"] == [SHA_A]
    horizon = start + timedelta(days=1)
    assert all(isinstance(row["dt"], date) and start <= row["dt"] < horizon for row in window)

    both = segments_in_window(conn, start=start, end=start + timedelta(days=2))
    assert {row["sha256"] for row in both if row["venue"] == "window"} == {SHA_A, SHA_B}


def test_a_bad_sha256_is_refused_by_the_check_constraint(
    conn: psycopg.Connection[Any],
) -> None:
    """The table's `raw_segment_sha256_check` is the enforcement, not a Python guard."""
    payload = _segment(venue="badsha", sha256="NOT-A-SHA256")
    with pytest.raises(psycopg.errors.CheckViolation):
        insert_segment(conn, **payload)
    assert _rows_for(conn, payload["dt"], venue="badsha") == []
