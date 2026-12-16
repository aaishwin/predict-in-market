"""Phase 10 task 4: the dead-letter store and the channel segment query.

The oracle is D4, D5 of the Phase 10 plan: one row per `(venue, payload_sha256)`, a re-refusal
is an idempotent update that clears `replayed_at`, `pending` is oldest first over unreplayed
rows, and `depth` counts only unreplayed rows for one venue.
"""

import uuid
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from typing import Any, cast

import psycopg
import pytest

from pme.contracts import DeadLetterReason
from pme.store.dead_letter import (
    depth,
    dlq_object_key,
    mark_replayed,
    pending,
    write_dead_letter,
)
from pme.store.partitions import (
    child_name,
    create_partition_sql,
    detach_sql,
    drop_sql,
    partition_start,
)
from pme.store.raw_segment import insert_segment, segments_for_channel

pytestmark = [pytest.mark.integration, pytest.mark.postgres]

SHA_A = "a" * 64
SHA_B = "b" * 64
SHA_C = "c" * 64


def unique_venue() -> str:
    return f"t{uuid.uuid4().hex[:12]}"


def run(conn: psycopg.Connection[Any], statement: str) -> None:
    # pi-lens-ignore: python-sql-injection
    conn.execute(cast(Any, statement))


@pytest.fixture
def venue(scratch_db: Any) -> Iterator[str]:
    name = unique_venue()
    yield name
    with scratch_db.connection() as conn:
        conn.execute("DELETE FROM dead_letter WHERE venue = %s", (name,))


@pytest.fixture
def raw_start(scratch_db: Any) -> Iterator[date]:
    start = partition_start("raw_segment", date.today())
    child = child_name("raw_segment", start)
    created = False
    with scratch_db.connection() as conn:
        exists = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (child,)).fetchone()
        if exists is not None and not exists[0]:
            run(conn, create_partition_sql("raw_segment", start))
            created = True
    try:
        yield start
    finally:
        if created:
            with scratch_db.connection() as conn:
                run(conn, detach_sql(child))
                run(conn, drop_sql(child))


def write(
    conn: psycopg.Connection[Any],
    *,
    venue: str,
    sha: str,
    reason: DeadLetterReason = DeadLetterReason.UNKNOWN_TICK,
    detail: str = "detail",
    venue_market_id: str | None = "KX1",
    bronze_object_key: str | None = None,
    ts_recv_ms: int = 1_000,
) -> None:
    write_dead_letter(
        conn,
        venue=venue,
        payload_sha256=sha,
        venue_market_id=venue_market_id,
        reason=reason,
        detail=detail,
        object_key=dlq_object_key("dlq", venue, sha),
        bronze_object_key=bronze_object_key,
        ts_recv_ms=ts_recv_ms,
    )


def fetch(conn: psycopg.Connection[Any], venue: str) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT venue, payload_sha256, venue_market_id, reason, detail, object_key, "
        "bronze_object_key, ts_recv_ms, replayed_at, created_at, updated_at "
        "FROM dead_letter WHERE venue = %s ORDER BY payload_sha256",
        (venue,),
    ).fetchall()
    columns = (
        "venue",
        "payload_sha256",
        "venue_market_id",
        "reason",
        "detail",
        "object_key",
        "bronze_object_key",
        "ts_recv_ms",
        "replayed_at",
        "created_at",
        "updated_at",
    )
    return [dict(zip(columns, row, strict=True)) for row in rows]


def insert_raw(
    conn: psycopg.Connection[Any],
    *,
    venue: str,
    sha: str,
    reason: str,
    ts_recv_ms: int,
) -> None:
    # pi-lens-ignore: python-sql-injection
    conn.execute(
        "INSERT INTO dead_letter (venue, payload_sha256, reason, detail, object_key, ts_recv_ms) "
        "VALUES (%s, %s, %s, 'detail', 'dlq/raw.json', %s)",
        (venue, sha, reason, ts_recv_ms),
    )


def test_dlq_object_key_is_prefix_venue_and_sha_json() -> None:
    assert dlq_object_key("dlq", "kalshi", SHA_A) == f"dlq/venue=kalshi/sha256={SHA_A}.json"
    assert (
        dlq_object_key("pme/dlq", "polymarket", SHA_B)
        == f"pme/dlq/venue=polymarket/sha256={SHA_B}.json"
    )
    assert dlq_object_key("a/b/c", "kalshi_x-1", SHA_C) == (
        f"a/b/c/venue=kalshi_x-1/sha256={SHA_C}.json"
    )


@pytest.mark.parametrize("prefix", ["", "/dlq", "dlq/", "dlq//x", " dlq", "dlq ", "dlq/../x"])
def test_dlq_object_key_rejects_an_unsafe_prefix(prefix: str) -> None:
    with pytest.raises(ValueError):
        dlq_object_key(prefix, "kalshi", SHA_A)


@pytest.mark.parametrize(
    "venue",
    ["", "Kalshi", "kal/shi", "kal shi", "kal.shi", "-kalshi", "_kalshi", "k" * 65, "kalshi\n"],
)
def test_dlq_object_key_rejects_an_unsafe_venue(venue: str) -> None:
    with pytest.raises(ValueError):
        dlq_object_key("dlq", venue, SHA_A)


def test_dlq_object_key_accepts_the_longest_venue() -> None:
    venue = "k" * 64

    assert dlq_object_key("dlq", venue, SHA_A) == f"dlq/venue={venue}/sha256={SHA_A}.json"


@pytest.mark.parametrize(
    "sha",
    ["", "a" * 63, "a" * 65, "A" * 64, "g" * 64, f"{SHA_A} ", f" {SHA_A}", f"{SHA_A}\n"],
)
def test_dlq_object_key_rejects_a_malformed_sha(sha: str) -> None:
    with pytest.raises(ValueError):
        dlq_object_key("dlq", "kalshi", sha)


def test_write_inserts_one_pending_row(scratch_db: Any, venue: str) -> None:
    sha = SHA_A
    with scratch_db.connection() as conn:
        write(
            conn,
            venue=venue,
            sha=sha,
            reason=DeadLetterReason.UNKNOWN_TICK,
            detail="tick 3 is not on the grid",
            venue_market_id="KXPROBE",
            ts_recv_ms=1_773_000_000_000,
        )
        rows = fetch(conn, venue)

    assert len(rows) == 1
    row = rows[0]
    assert row["venue"] == venue
    assert row["payload_sha256"] == sha
    assert row["venue_market_id"] == "KXPROBE"
    assert row["reason"] == "UNKNOWN_TICK"
    assert row["detail"] == "tick 3 is not on the grid"
    assert row["object_key"] == dlq_object_key("dlq", venue, sha)
    assert row["bronze_object_key"] is None
    assert row["ts_recv_ms"] == 1_773_000_000_000
    assert row["replayed_at"] is None
    assert row["created_at"] is not None
    assert row["updated_at"] is not None


def test_a_re_refusal_after_replay_updates_the_same_row_and_clears_replayed_at(
    scratch_db: Any, venue: str
) -> None:
    sha = SHA_A
    with scratch_db.connection() as conn:
        write(
            conn,
            venue=venue,
            sha=sha,
            reason=DeadLetterReason.WRONG_FIELD_TYPE,
            detail="first refusal",
            venue_market_id="KX1",
            ts_recv_ms=1_000,
        )
        first = fetch(conn, venue)[0]

        assert mark_replayed(conn, venue=venue, payload_sha256=sha) is True
        replayed = fetch(conn, venue)[0]
        assert replayed["replayed_at"] is not None
        queued = [
            row["payload_sha256"] for row in pending(conn, limit=10_000) if row["venue"] == venue
        ]
        assert queued == []

        write(
            conn,
            venue=venue,
            sha=sha,
            reason=DeadLetterReason.INVALID_CLAIM,
            detail="second refusal",
            venue_market_id="KX2",
            bronze_object_key="bronze/venue=kalshi/part.parquet",
            ts_recv_ms=2_000,
        )
        rows = fetch(conn, venue)

    assert len(rows) == 1
    row = rows[0]
    assert row["reason"] == "INVALID_CLAIM"
    assert row["detail"] == "second refusal"
    assert row["venue_market_id"] == "KX2"
    assert row["bronze_object_key"] == "bronze/venue=kalshi/part.parquet"
    assert row["ts_recv_ms"] == 2_000
    assert row["replayed_at"] is None
    assert row["created_at"] == first["created_at"]
    assert row["payload_sha256"] == sha


def test_a_re_refusal_requeues_the_row_for_pending(scratch_db: Any, venue: str) -> None:
    sha = SHA_A
    with scratch_db.connection() as conn:
        write(conn, venue=venue, sha=sha)
        assert mark_replayed(conn, venue=venue, payload_sha256=sha) is True
        assert [row["venue"] for row in pending(conn, limit=10_000) if row["venue"] == venue] == []

        write(conn, venue=venue, sha=sha, reason=DeadLetterReason.UNKNOWN_STATUS, detail="again")
        queued = [
            row["payload_sha256"] for row in pending(conn, limit=10_000) if row["venue"] == venue
        ]

    assert queued == [sha]


def test_mark_replayed_is_true_once_and_false_afterwards(scratch_db: Any, venue: str) -> None:
    sha = SHA_A
    with scratch_db.connection() as conn:
        write(conn, venue=venue, sha=sha)

        assert mark_replayed(conn, venue=venue, payload_sha256=sha) is True
        assert mark_replayed(conn, venue=venue, payload_sha256=sha) is False
        assert mark_replayed(conn, venue=venue, payload_sha256=SHA_B) is False
        assert mark_replayed(conn, venue=venue + "x", payload_sha256=sha) is False
        rows = fetch(conn, venue)

    assert len(rows) == 1
    assert rows[0]["replayed_at"] is not None
    assert rows[0]["reason"] == "UNKNOWN_TICK"
    assert rows[0]["detail"] == "detail"


def test_two_venues_may_hold_the_same_payload_sha(scratch_db: Any) -> None:
    first = unique_venue()
    second = unique_venue()
    sha = SHA_A
    try:
        with scratch_db.connection() as conn:
            write(conn, venue=first, sha=sha, detail="from the first venue")
            write(conn, venue=second, sha=sha, detail="from the second venue")
            assert fetch(conn, first)[0]["detail"] == "from the first venue"
            assert fetch(conn, second)[0]["detail"] == "from the second venue"
    finally:
        with scratch_db.connection() as conn:
            conn.execute("DELETE FROM dead_letter WHERE venue = ANY(%s)", ([first, second],))


def test_pending_orders_by_created_at_venue_and_sha_and_excludes_replayed(
    scratch_db: Any,
) -> None:
    prefix = uuid.uuid4().hex[:8]
    venue_a = f"{prefix}aaa"
    venue_b = f"{prefix}aab"
    older = datetime(2001, 1, 1, tzinfo=UTC)
    newer = older + timedelta(seconds=1)
    try:
        with scratch_db.connection() as conn:
            write(conn, venue=venue_b, sha=SHA_C)
            write(conn, venue=venue_a, sha=SHA_C)
            write(conn, venue=venue_a, sha=SHA_A)
            write(conn, venue=venue_b, sha=SHA_A)
            for venue_name, sha, stamp in (
                (venue_b, SHA_C, older),
                (venue_b, SHA_A, newer),
                (venue_a, SHA_C, newer),
                (venue_a, SHA_A, newer),
            ):
                conn.execute(
                    "UPDATE dead_letter SET created_at = %s "
                    "WHERE venue = %s AND payload_sha256 = %s",
                    (stamp, venue_name, sha),
                )
            assert mark_replayed(conn, venue=venue_a, payload_sha256=SHA_A) is True

            expected = [
                (venue_b, SHA_C),
                (venue_a, SHA_C),
                (venue_b, SHA_A),
            ]
            assert [(row["venue"], row["payload_sha256"]) for row in pending(conn, limit=3)] == (
                expected
            )
            assert [(row["venue"], row["payload_sha256"]) for row in pending(conn, limit=1)] == (
                expected[:1]
            )
            full = pending(conn, limit=10_000)
            filtered = [
                (row["venue"], row["payload_sha256"])
                for row in full
                if row["venue"] in (venue_a, venue_b)
            ]
            assert filtered == expected
    finally:
        with scratch_db.connection() as conn:
            conn.execute("DELETE FROM dead_letter WHERE venue = ANY(%s)", ([venue_a, venue_b],))


@pytest.mark.parametrize("limit", [0, -1, -1_000])
def test_pending_refuses_a_limit_below_one(scratch_db: Any, limit: int) -> None:
    with scratch_db.connection() as conn, pytest.raises(ValueError):
        pending(conn, limit=limit)


def test_pending_rows_carry_what_a_replay_needs(scratch_db: Any, venue: str) -> None:
    with scratch_db.connection() as conn:
        write(
            conn,
            venue=venue,
            sha=SHA_A,
            reason=DeadLetterReason.PAGE_NOT_DECODABLE,
            detail="page was not utf-8",
            bronze_object_key="bronze/venue=kalshi/p1.json",
            ts_recv_ms=42,
        )
        rows = [row for row in pending(conn, limit=10_000) if row["venue"] == venue]

    assert len(rows) == 1
    row = rows[0]
    assert row["payload_sha256"] == SHA_A
    assert row["reason"] == "PAGE_NOT_DECODABLE"
    assert row["detail"] == "page was not utf-8"
    assert row["object_key"] == dlq_object_key("dlq", venue, SHA_A)
    assert row["bronze_object_key"] == "bronze/venue=kalshi/p1.json"
    assert row["ts_recv_ms"] == 42


def test_depth_counts_only_unreplayed_rows_for_one_venue(scratch_db: Any) -> None:
    first = unique_venue()
    second = unique_venue()
    try:
        with scratch_db.connection() as conn:
            write(conn, venue=first, sha=SHA_A)
            write(conn, venue=first, sha=SHA_B)
            write(conn, venue=first, sha=SHA_C)
            write(conn, venue=second, sha=SHA_A)
            assert depth(conn, venue=first) == 3
            assert depth(conn, venue=second) == 1

            assert mark_replayed(conn, venue=first, payload_sha256=SHA_B) is True
            assert depth(conn, venue=first) == 2
            assert depth(conn, venue=second) == 1

            write(conn, venue=first, sha=SHA_B, detail="refused again")
            assert depth(conn, venue=first) == 3
            assert depth(conn, venue=unique_venue()) == 0
    finally:
        with scratch_db.connection() as conn:
            conn.execute("DELETE FROM dead_letter WHERE venue = ANY(%s)", ([first, second],))


def test_a_malformed_sha_or_negative_ts_is_refused_by_the_store(
    scratch_db: Any, venue: str
) -> None:
    def raw_write(sha: str, ts_recv_ms: int) -> None:
        # The object-key builder rejects a bad sha first, so call the writer directly to
        # reach the CHECK constraint with an unsafe value.
        write_dead_letter(
            conn,
            venue=venue,
            payload_sha256=sha,
            venue_market_id=None,
            reason=DeadLetterReason.UNKNOWN_TICK,
            detail="detail",
            object_key="dlq/raw.json",
            bronze_object_key=None,
            ts_recv_ms=ts_recv_ms,
        )

    with scratch_db.connection() as conn:
        for bad_sha in ("NOT-A-SHA256", "A" * 64, "a" * 63, "a" * 65, ""):
            with pytest.raises(psycopg.errors.CheckViolation) as rejected:
                raw_write(bad_sha, 1_000)
            assert rejected.value.sqlstate == "23514", bad_sha

        with pytest.raises(psycopg.errors.CheckViolation) as negative:
            raw_write(SHA_A, -1)
        assert negative.value.sqlstate == "23514"

        assert fetch(conn, venue) == []


def test_an_unknown_reason_and_a_duplicate_key_are_refused_by_the_store(
    scratch_db: Any, venue: str
) -> None:
    with scratch_db.connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation) as rejected:
            insert_raw(conn, venue=venue, sha=SHA_A, reason="BOGUS", ts_recv_ms=1_000)
        assert rejected.value.sqlstate == "23514"
        assert fetch(conn, venue) == []

        insert_raw(conn, venue=venue, sha=SHA_A, reason="UNKNOWN_TICK", ts_recv_ms=1_000)
        with pytest.raises(psycopg.errors.UniqueViolation) as duplicate:
            insert_raw(conn, venue=venue, sha=SHA_A, reason="INVALID_CLAIM", ts_recv_ms=2_000)
        assert duplicate.value.sqlstate == "23505"

        rows = fetch(conn, venue)
    assert len(rows) == 1
    assert rows[0]["reason"] == "UNKNOWN_TICK"


def test_segments_for_channel_filters_by_venue_and_channel_and_orders_by_first_ts_ms(
    scratch_db: Any, raw_start: date
) -> None:
    venue = unique_venue()
    channel = "rest_markets"
    start = raw_start
    object_key = f"bronze/venue={venue}/channel={channel}/part.parquet"

    def add(
        sha: str,
        first_ts_ms: int | None,
        dt: date,
        chan: str = channel,
        where: str = venue,
    ) -> bool:
        return insert_segment(
            conn,
            venue=where,
            channel=chan,
            sha256=sha,
            object_key=object_key,
            byte_size=64,
            row_count=1,
            dt=dt,
            first_ts_ms=first_ts_ms,
            last_ts_ms=None if first_ts_ms is None else first_ts_ms + 10,
        )

    with scratch_db.connection() as conn:
        assert add(SHA_A, None, start) is True
        assert add(SHA_B, 1_000, start) is True
        assert add(SHA_C, 1_000, start) is True
        assert add("d" * 64, 500, start) is True
        assert add("e" * 64, 1, start, chan="orderbook_delta") is True
        assert add("f" * 64, 1, start, where=venue + "other") is True

        rows = segments_for_channel(conn, venue=venue, channel=channel)
        assert [row["sha256"] for row in rows] == [SHA_A, "d" * 64, SHA_B, SHA_C]
        assert {row["venue"] for row in rows} == {venue}
        assert {row["channel"] for row in rows} == {channel}
        assert [row["first_ts_ms"] for row in rows] == [None, 500, 1_000, 1_000]
        assert segments_for_channel(conn, venue=venue, channel="no-such-channel") == []
        assert segments_for_channel(conn, venue=unique_venue(), channel=channel) == []


def test_segments_for_channel_breaks_a_first_ts_ms_tie_on_dt_then_sha256(
    scratch_db: Any, raw_start: date
) -> None:
    venue = unique_venue()
    channel = "rest_markets_tie"
    start = raw_start
    later = start + timedelta(days=1)

    with scratch_db.connection() as conn:
        # dt=start+1 sorts after dt=start even though its sha256 sorts first.
        assert insert_segment(
            conn,
            venue=venue,
            channel=channel,
            sha256="0" * 64,
            object_key="bronze/tie-0.parquet",
            byte_size=64,
            row_count=1,
            dt=later,
            first_ts_ms=1_000,
        )
        assert insert_segment(
            conn,
            venue=venue,
            channel=channel,
            sha256="1" * 64,
            object_key="bronze/tie-1.parquet",
            byte_size=64,
            row_count=1,
            dt=start,
            first_ts_ms=1_000,
        )
        rows = segments_for_channel(conn, venue=venue, channel=channel)

    assert [row["dt"] for row in rows] == [start, later]
    assert [row["sha256"] for row in rows] == ["1" * 64, "0" * 64]
