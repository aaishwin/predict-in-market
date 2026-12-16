"""Phase 10 task 4: `write_market_version` against the scratch Postgres.

The oracle is D8 of the Phase 10 plan: a changed `claim_hash` closes the open row and inserts
a new one, a matching `claim_hash` is a no-op, `valid` is keyed on the frame's `ts_recv_ms`,
and a missing `market` row returns `IDENTITY_UNRESOLVED` without writing anything.
"""

import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any, Final, LiteralString

import psycopg
import pytest
from psycopg.rows import dict_row
from pydantic import ValidationError

from pme.contracts import (
    ClaimFields,
    Comparator,
    GroupRole,
    MarketStatus,
    MarketVersion,
    Outcome,
    claim_hash,
    clause_hash,
)
from pme.store.market_version import VersionWrite, write_market_version

pytestmark = [pytest.mark.integration, pytest.mark.postgres]

RULES: Final[str] = "Resolves YES if the printed value is at least 4.5."
CLAUSE_HASH: Final[str] = clause_hash(RULES)
EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=UTC)
TS: Final[int] = 1_773_000_000_000

SELECT_ROWS: Final[LiteralString] = (
    "SELECT version_id, claim_hash, clause_hash, market_type, group_role, comparator, "
    "threshold_micros, cap_threshold_micros, deadline_ms, time_basis, tick_micros, "
    "settlement_authority, "
    "settlement_authority_proxied, rules_primary, rules_secondary, "
    "upper_inf(valid) AS open, lower(valid) AS lower_bound, upper(valid) AS upper_bound, "
    "lower(valid) = TIMESTAMPTZ 'epoch' + %(ts)s * INTERVAL '1 millisecond' AS lower_is_ts "
    "FROM market_version WHERE market_id = %(market_id)s "
    "ORDER BY lower(valid), version_id"
)

INSERT_MARKET: Final = (
    "INSERT INTO market (market_id, venue, venue_market_id, market_type, group_role, status, "
    "group_cardinality) VALUES (%(market_id)s, 'kalshi', %(venue_market_id)s, 'binary', "
    "'MEMBER', 'ACTIVE', 2)"
)


def query(
    conn: psycopg.Connection[Any], statement: LiteralString, params: dict[str, object]
) -> list[dict[str, Any]]:
    # pi-lens-ignore: python-sql-injection
    return conn.cursor(row_factory=dict_row).execute(statement, params).fetchall()


def market_version(**overrides: Any) -> MarketVersion:
    fields: dict[str, Any] = {
        "venue": "kalshi",
        "venue_market_id": "KXCPIYOY-26DEC-T4.5",
        "market_type": "binary",
        "group_role": GroupRole.MEMBER,
        "comparator": Comparator.GE,
        "threshold_micros": 4_500_000,
        "deadline_ms": 1_800_000_000_000,
        "time_basis": "instant",
        "tick_micros": 10_000,
        "settlement_authority": "BLS",
        "settlement_authority_proxied": False,
        "rules_primary": RULES,
        "rules_secondary": None,
        "market_status": MarketStatus.ACTIVE,
        "outcomes": (Outcome(index=0, label="YES"), Outcome(index=1, label="NO")),
    }
    fields.update(overrides)
    return MarketVersion(**fields)


def claim_of(version: MarketVersion, subject: str = "kalshi:KXCPIYOY-26DEC-T4.5") -> str:
    return claim_hash(ClaimFields.from_market_version(version, subject=subject))


@pytest.fixture
def market_factory(scratch_db: Any) -> Iterator[Callable[[], str]]:
    created: list[str] = []

    def make() -> str:
        market_id = f"mkt_{uuid.uuid4().hex[:12]}"
        with scratch_db.connection() as conn:
            # pi-lens-ignore: python-sql-injection
            conn.execute(INSERT_MARKET, {"market_id": market_id, "venue_market_id": market_id})
        created.append(market_id)
        return market_id

    yield make
    with scratch_db.connection() as conn:
        for market_id in created:
            conn.execute("DELETE FROM market_version WHERE market_id = %s", (market_id,))
            conn.execute("DELETE FROM market WHERE market_id = %s", (market_id,))


def rows_for(
    conn: psycopg.Connection[Any], market_id: str, ts_recv_ms: int = TS
) -> list[dict[str, Any]]:
    return query(conn, SELECT_ROWS, {"market_id": market_id, "ts": ts_recv_ms})


def test_the_version_write_enum_has_exactly_the_three_outcomes() -> None:
    assert list(VersionWrite) == [
        VersionWrite.INSERTED,
        VersionWrite.UNCHANGED,
        VersionWrite.IDENTITY_UNRESOLVED,
    ]
    assert VersionWrite.INSERTED == "INSERTED"
    assert VersionWrite("UNCHANGED") is VersionWrite.UNCHANGED


def test_first_write_inserts_one_open_row(scratch_db: Any, market_factory: Any) -> None:
    market_id = market_factory()
    version = market_version()
    ch = claim_of(version)

    with scratch_db.connection() as conn:
        result = write_market_version(
            conn,
            market_id=market_id,
            version=version,
            claim_hash=ch,
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        assert result is VersionWrite.INSERTED

        rows = rows_for(conn, market_id)
        assert len(rows) == 1
        row = rows[0]
        assert row["open"] is True
        assert row["claim_hash"] == ch
        assert row["clause_hash"] == CLAUSE_HASH
        assert row["lower_bound"] == EPOCH + timedelta(milliseconds=TS)
        assert row["lower_is_ts"] is True
        assert row["upper_bound"] is None
        assert row["market_type"] == "binary"
        assert row["group_role"] == "MEMBER"
        assert row["comparator"] == "GE"
        assert row["threshold_micros"] == 4_500_000
        assert row["cap_threshold_micros"] is None
        assert row["deadline_ms"] == 1_800_000_000_000
        assert row["time_basis"] == "instant"
        assert row["tick_micros"] == 10_000
        assert row["settlement_authority"] == "BLS"
        assert row["settlement_authority_proxied"] is False
        assert row["rules_primary"] == RULES
        assert row["rules_secondary"] is None


@pytest.mark.parametrize("ts_recv_ms", [0, 1, 999, 1_000, 1_773_000_000_000, 2**41])
def test_valid_starts_at_epoch_plus_ts_recv_ms_milliseconds(
    scratch_db: Any, market_factory: Any, ts_recv_ms: int
) -> None:
    market_id = market_factory()
    version = market_version()

    with scratch_db.connection() as conn:
        write_market_version(
            conn,
            market_id=market_id,
            version=version,
            claim_hash=claim_of(version),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=ts_recv_ms,
        )
        rows = rows_for(conn, market_id, ts_recv_ms=ts_recv_ms)

    assert len(rows) == 1
    assert rows[0]["lower_bound"] == EPOCH + timedelta(milliseconds=ts_recv_ms)
    assert rows[0]["lower_is_ts"] is True
    assert rows[0]["open"] is True


def test_identical_rewrite_is_unchanged_and_leaves_one_row(
    scratch_db: Any, market_factory: Any
) -> None:
    market_id = market_factory()
    version = market_version()
    ch = claim_of(version)

    with scratch_db.connection() as conn:
        first = write_market_version(
            conn,
            market_id=market_id,
            version=version,
            claim_hash=ch,
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        assert first is VersionWrite.INSERTED
        before = rows_for(conn, market_id)

        second = write_market_version(
            conn,
            market_id=market_id,
            version=version,
            claim_hash=ch,
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS + 5_000,
        )
        assert second is VersionWrite.UNCHANGED

        after = rows_for(conn, market_id)
        assert len(after) == 1
        assert after == before


def test_changed_claim_at_a_later_ts_closes_the_open_row_and_inserts(
    scratch_db: Any, market_factory: Any
) -> None:
    market_id = market_factory()
    before_version = market_version()
    after_version = market_version(threshold_micros=5_000_000)
    later = TS + 60_000
    new_clause = clause_hash("Resolves YES if the printed value is at least 5.0.")

    with scratch_db.connection() as conn:
        write_market_version(
            conn,
            market_id=market_id,
            version=before_version,
            claim_hash=claim_of(before_version),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        result = write_market_version(
            conn,
            market_id=market_id,
            version=after_version,
            claim_hash=claim_of(after_version),
            clause_hash=new_clause,
            ts_recv_ms=later,
        )
        assert result is VersionWrite.INSERTED

        rows = rows_for(conn, market_id)
        assert len(rows) == 2
        old, new = rows
        assert old["claim_hash"] == claim_of(before_version)
        assert old["open"] is False
        assert old["lower_bound"] == EPOCH + timedelta(milliseconds=TS)
        assert old["upper_bound"] == EPOCH + timedelta(milliseconds=later)
        assert new["claim_hash"] == claim_of(after_version)
        assert new["clause_hash"] == new_clause
        assert new["open"] is True
        assert new["lower_bound"] == old["upper_bound"]
        assert new["threshold_micros"] == 5_000_000
        assert new["upper_bound"] is None


@pytest.mark.parametrize("second_ts", [TS, TS - 1])
def test_changed_claim_at_or_before_the_open_start_updates_in_place(
    scratch_db: Any, market_factory: Any, second_ts: int
) -> None:
    market_id = market_factory()
    first_version = market_version()
    second_version = market_version(threshold_micros=5_000_000)
    new_clause = clause_hash("Resolves YES if the printed value is at least 5.0.")

    with scratch_db.connection() as conn:
        write_market_version(
            conn,
            market_id=market_id,
            version=first_version,
            claim_hash=claim_of(first_version),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        result = write_market_version(
            conn,
            market_id=market_id,
            version=second_version,
            claim_hash=claim_of(second_version),
            clause_hash=new_clause,
            ts_recv_ms=second_ts,
        )
        assert result is VersionWrite.INSERTED

        rows = rows_for(conn, market_id)
        assert len(rows) == 1
        row = rows[0]
        assert row["claim_hash"] == claim_of(second_version)
        assert row["clause_hash"] == new_clause
        assert row["threshold_micros"] == 5_000_000
        assert row["open"] is True
        assert row["lower_bound"] == EPOCH + timedelta(milliseconds=TS)
        assert row["upper_bound"] is None


def test_an_in_place_update_leaves_closed_history_untouched(
    scratch_db: Any, market_factory: Any
) -> None:
    market_id = market_factory()
    first = market_version()
    second = market_version(threshold_micros=5_000_000)
    third = market_version(threshold_micros=5_500_000)
    switch_ts = TS + 60_000

    with scratch_db.connection() as conn:
        write_market_version(
            conn,
            market_id=market_id,
            version=first,
            claim_hash=claim_of(first),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        write_market_version(
            conn,
            market_id=market_id,
            version=second,
            claim_hash=claim_of(second),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=switch_ts,
        )
        before = rows_for(conn, market_id)
        result = write_market_version(
            conn,
            market_id=market_id,
            version=third,
            claim_hash=claim_of(third),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=switch_ts,
        )
        assert result is VersionWrite.INSERTED
        after = rows_for(conn, market_id)

    assert len(after) == 2
    assert after[0] == before[0]
    assert after[0]["claim_hash"] == claim_of(first)
    assert after[1]["version_id"] == before[1]["version_id"]
    assert after[1]["claim_hash"] == claim_of(third)
    assert after[1]["threshold_micros"] == 5_500_000
    assert after[1]["open"] is True
    assert after[1]["upper_bound"] is None


def test_a_missing_market_row_returns_identity_unresolved_and_writes_nothing(
    scratch_db: Any,
) -> None:
    market_id = f"mkt_absent_{uuid.uuid4().hex[:12]}"
    version = market_version()

    with scratch_db.connection() as conn:
        result = write_market_version(
            conn,
            market_id=market_id,
            version=version,
            claim_hash=claim_of(version),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        assert result is VersionWrite.IDENTITY_UNRESOLVED
        assert rows_for(conn, market_id) == []


def test_a_rejected_clause_hash_rolls_the_whole_write_back(
    scratch_db: Any, market_factory: Any
) -> None:
    market_id = market_factory()
    first = market_version()
    second = market_version(threshold_micros=5_000_000)

    with scratch_db.connection() as conn:
        write_market_version(
            conn,
            market_id=market_id,
            version=first,
            claim_hash=claim_of(first),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )

        with pytest.raises(psycopg.errors.CheckViolation) as rejected:
            write_market_version(
                conn,
                market_id=market_id,
                version=second,
                claim_hash=claim_of(second),
                clause_hash="not-a-clause-hash",
                ts_recv_ms=TS + 60_000,
            )
        assert rejected.value.sqlstate == "23514"

        rows = rows_for(conn, market_id)
        assert len(rows) == 1
        assert rows[0]["claim_hash"] == claim_of(first)
        assert rows[0]["open"] is True
        assert rows[0]["upper_bound"] is None


def test_a_rejected_first_write_leaves_zero_rows(scratch_db: Any, market_factory: Any) -> None:
    market_id = market_factory()
    version = market_version()

    with scratch_db.connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation):
            write_market_version(
                conn,
                market_id=market_id,
                version=version,
                claim_hash=claim_of(version),
                clause_hash="v1:short",
                ts_recv_ms=TS,
            )
        assert rows_for(conn, market_id) == []


def test_a_concurrent_changed_claim_write_waits_for_the_open_row_lock(
    scratch_db: Any, market_factory: Any
) -> None:
    market_id = market_factory()
    first = market_version()
    second = market_version(threshold_micros=5_000_000)
    third = market_version(threshold_micros=5_500_000)

    with scratch_db.connection() as conn:
        write_market_version(
            conn,
            market_id=market_id,
            version=first,
            claim_hash=claim_of(first),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )

    with scratch_db.connection(autocommit=False) as holder:
        # The SELECT opens the outer transaction, so the write below stays a savepoint and
        # holds the open-row lock until this connection commits.
        holder.execute("SELECT 1")
        uncommitted = write_market_version(
            holder,
            market_id=market_id,
            version=second,
            claim_hash=claim_of(second),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS + 5_000,
        )
        assert uncommitted is VersionWrite.INSERTED

        with scratch_db.connection() as rival:
            rival.execute("SET statement_timeout = '250ms'")
            with pytest.raises(psycopg.errors.QueryCanceled) as blocked:
                write_market_version(
                    rival,
                    market_id=market_id,
                    version=third,
                    claim_hash=claim_of(third),
                    clause_hash=CLAUSE_HASH,
                    ts_recv_ms=TS + 6_000,
                )
            assert blocked.value.sqlstate == "57014"
        holder.commit()

    with scratch_db.connection() as conn:
        retried = write_market_version(
            conn,
            market_id=market_id,
            version=third,
            claim_hash=claim_of(third),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS + 6_000,
        )
        assert retried is VersionWrite.INSERTED

        rows = rows_for(conn, market_id)

    assert [row["claim_hash"] for row in rows] == [
        claim_of(first),
        claim_of(second),
        claim_of(third),
    ]
    assert [row["open"] for row in rows] == [False, False, True]
    second_start = EPOCH + timedelta(milliseconds=TS + 5_000)
    third_start = EPOCH + timedelta(milliseconds=TS + 6_000)
    assert rows[0]["upper_bound"] == rows[1]["lower_bound"] == second_start
    assert rows[1]["upper_bound"] == rows[2]["lower_bound"] == third_start


def test_two_concurrent_first_writes_serialize_on_the_exclusion_constraint(
    scratch_db: Any, market_factory: Any
) -> None:
    market_id = market_factory()
    first = market_version()
    second = market_version(threshold_micros=5_000_000)

    with scratch_db.connection(autocommit=False) as holder:
        holder.execute("SELECT 1")
        inserted = write_market_version(
            holder,
            market_id=market_id,
            version=first,
            claim_hash=claim_of(first),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        assert inserted is VersionWrite.INSERTED

        with scratch_db.connection() as rival:
            rival.execute("SET statement_timeout = '250ms'")
            with pytest.raises(psycopg.errors.QueryCanceled) as blocked:
                write_market_version(
                    rival,
                    market_id=market_id,
                    version=second,
                    claim_hash=claim_of(second),
                    clause_hash=CLAUSE_HASH,
                    ts_recv_ms=TS + 1_000,
                )
            assert blocked.value.sqlstate == "57014"
        holder.commit()

    with scratch_db.connection() as conn:
        assert rows_for(conn, market_id)[0]["claim_hash"] == claim_of(first)
        retried = write_market_version(
            conn,
            market_id=market_id,
            version=second,
            claim_hash=claim_of(second),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS + 1_000,
        )
        rows = rows_for(conn, market_id)

    assert retried is VersionWrite.INSERTED
    assert len(rows) == 2
    assert [row["claim_hash"] for row in rows] == [claim_of(first), claim_of(second)]
    assert [row["open"] for row in rows] == [False, True]


def test_same_claim_hash_with_a_different_clause_hash_is_still_unchanged(
    scratch_db: Any, market_factory: Any
) -> None:
    # Contract boundary: the close/insert decision keys on `claim_hash` alone, so a clause-only
    # change does not open a new version row.
    market_id = market_factory()
    version = market_version()
    ch = claim_of(version)
    other_clause = clause_hash("A reworded rule that leaves the claim unchanged.")

    with scratch_db.connection() as conn:
        write_market_version(
            conn,
            market_id=market_id,
            version=version,
            claim_hash=ch,
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        result = write_market_version(
            conn,
            market_id=market_id,
            version=version,
            claim_hash=ch,
            clause_hash=other_clause,
            ts_recv_ms=TS + 60_000,
        )
        rows = rows_for(conn, market_id)

    assert result is VersionWrite.UNCHANGED
    assert len(rows) == 1
    assert rows[0]["clause_hash"] == CLAUSE_HASH


FLOOR_MICROS: Final[int] = 30_000_000_000
CAP_MICROS: Final[int] = 35_000_000_000

INSERT_BUCKET_ROW: Final[LiteralString] = (
    "INSERT INTO market_version (market_id, valid, claim_hash, clause_hash, market_type, "
    "group_role, comparator, threshold_micros, cap_threshold_micros, time_basis, tick_micros) "
    "VALUES (%(market_id)s, tstzrange(%(lower)s::timestamptz, %(upper)s::timestamptz, '[)'), "
    "'hash_probe', %(clause)s, 'binary', 'MEMBER', %(comparator)s, %(threshold)s, %(cap)s, "
    "'instant', 10000)"
)


def bucket_version(floor_micros: int = FLOOR_MICROS, cap_micros: int = CAP_MICROS) -> MarketVersion:
    return market_version(
        comparator=Comparator.BETWEEN,
        threshold_micros=floor_micros,
        cap_threshold_micros=cap_micros,
    )


def test_a_bucket_version_round_trips_both_bounds_through_insert(
    scratch_db: Any, market_factory: Any
) -> None:
    market_id = market_factory()
    version = bucket_version()

    with scratch_db.connection() as conn:
        result = write_market_version(
            conn,
            market_id=market_id,
            version=version,
            claim_hash=claim_of(version),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        assert result is VersionWrite.INSERTED
        rows = rows_for(conn, market_id)

    assert len(rows) == 1
    assert rows[0]["comparator"] == "BETWEEN"
    assert rows[0]["threshold_micros"] == FLOOR_MICROS
    assert rows[0]["cap_threshold_micros"] == CAP_MICROS


def test_a_moved_cap_closes_the_bucket_row_and_inserts_the_new_bound(
    scratch_db: Any, market_factory: Any
) -> None:
    market_id = market_factory()
    first = bucket_version()
    second = bucket_version(cap_micros=CAP_MICROS + 5_000_000_000)
    later = TS + 60_000

    with scratch_db.connection() as conn:
        write_market_version(
            conn,
            market_id=market_id,
            version=first,
            claim_hash=claim_of(first),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        result = write_market_version(
            conn,
            market_id=market_id,
            version=second,
            claim_hash=claim_of(second),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=later,
        )
        assert result is VersionWrite.INSERTED
        rows = rows_for(conn, market_id)

    assert len(rows) == 2
    old, new = rows
    assert old["cap_threshold_micros"] == CAP_MICROS
    assert old["open"] is False
    assert new["cap_threshold_micros"] == CAP_MICROS + 5_000_000_000
    assert new["threshold_micros"] == FLOOR_MICROS
    assert new["claim_hash"] == claim_of(second) != old["claim_hash"]
    assert new["open"] is True


def test_a_moved_cap_at_the_earlier_ts_updates_the_bucket_row_in_place(
    scratch_db: Any, market_factory: Any
) -> None:
    market_id = market_factory()
    first = bucket_version()
    second = bucket_version(floor_micros=FLOOR_MICROS + 1_000_000_000)

    with scratch_db.connection() as conn:
        write_market_version(
            conn,
            market_id=market_id,
            version=first,
            claim_hash=claim_of(first),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        result = write_market_version(
            conn,
            market_id=market_id,
            version=second,
            claim_hash=claim_of(second),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        assert result is VersionWrite.INSERTED
        rows = rows_for(conn, market_id)

    assert len(rows) == 1
    assert rows[0]["comparator"] == "BETWEEN"
    assert rows[0]["threshold_micros"] == FLOOR_MICROS + 1_000_000_000
    assert rows[0]["cap_threshold_micros"] == CAP_MICROS
    assert rows[0]["claim_hash"] == claim_of(second)
    assert rows[0]["open"] is True


def test_an_in_place_update_can_leave_between_for_a_point_claim(
    scratch_db: Any, market_factory: Any
) -> None:
    market_id = market_factory()
    bucket = bucket_version()
    point = market_version()

    with scratch_db.connection() as conn:
        write_market_version(
            conn,
            market_id=market_id,
            version=bucket,
            claim_hash=claim_of(bucket),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        result = write_market_version(
            conn,
            market_id=market_id,
            version=point,
            claim_hash=claim_of(point),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        assert result is VersionWrite.INSERTED
        rows = rows_for(conn, market_id)

    assert len(rows) == 1
    assert rows[0]["comparator"] == "GE"
    assert rows[0]["threshold_micros"] == 4_500_000
    assert rows[0]["cap_threshold_micros"] is None, "the stale cap must be cleared"


@pytest.mark.parametrize(
    ("comparator", "threshold", "cap"),
    [
        pytest.param("EQ", 100, 200, id="eq-with-cap"),
        pytest.param("GE", 100, 200, id="ge-with-cap"),
        pytest.param("LT", 100, 200, id="lt-with-cap"),
        pytest.param("BETWEEN", 100, None, id="between-without-cap"),
        pytest.param("BETWEEN", None, 200, id="between-without-floor"),
        pytest.param("BETWEEN", None, None, id="between-without-bounds"),
        pytest.param("BETWEEN", 200, 100, id="between-floor-above-cap"),
        pytest.param("BETWEEN", 100, 100, id="between-floor-equals-cap"),
    ],
)
def test_the_database_rejects_a_row_that_breaks_the_bucket_shape(
    scratch_db: Any, market_factory: Any, comparator: str, threshold: int | None, cap: int | None
) -> None:
    market_id = market_factory()

    with scratch_db.connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation) as rejected:
            # pi-lens-ignore: python-sql-injection
            conn.execute(
                INSERT_BUCKET_ROW,
                {
                    "market_id": market_id,
                    "lower": EPOCH + timedelta(milliseconds=TS),
                    "upper": EPOCH + timedelta(milliseconds=TS + 1_000),
                    "clause": CLAUSE_HASH,
                    "comparator": comparator,
                    "threshold": threshold,
                    "cap": cap,
                },
            )
        assert rejected.value.sqlstate == "23514"
        assert rows_for(conn, market_id) == []


def test_the_database_accepts_a_well_formed_bucket_row(
    scratch_db: Any, market_factory: Any
) -> None:
    market_id = market_factory()

    with scratch_db.connection() as conn:
        # pi-lens-ignore: python-sql-injection
        conn.execute(
            INSERT_BUCKET_ROW,
            {
                "market_id": market_id,
                "lower": EPOCH + timedelta(milliseconds=TS),
                "upper": EPOCH + timedelta(milliseconds=TS + 1_000),
                "clause": CLAUSE_HASH,
                "comparator": "BETWEEN",
                "threshold": -5,
                "cap": 5,
            },
        )
        rows = rows_for(conn, market_id)

    assert len(rows) == 1
    assert (rows[0]["threshold_micros"], rows[0]["cap_threshold_micros"]) == (-5, 5)


INT64_MIN: Final[int] = -(2**63)
INT64_MAX: Final[int] = 2**63 - 1


def test_a_bucket_bound_above_the_bigint_range_is_rejected_by_the_contract() -> None:
    with pytest.raises(ValidationError) as rejected:
        bucket_version(floor_micros=10**20, cap_micros=10**20 + 1_000_000)

    assert sorted(error["loc"][0] for error in rejected.value.errors()) == [
        "cap_threshold_micros",
        "threshold_micros",
    ]


def test_a_bucket_at_the_signed_64_bit_extremes_passes_contract_validation() -> None:
    version = bucket_version(floor_micros=INT64_MIN, cap_micros=INT64_MAX)

    assert (version.threshold_micros, version.cap_threshold_micros) == (INT64_MIN, INT64_MAX)


def test_a_bucket_bound_at_two_to_the_sixtythree_is_rejected_by_the_contract() -> None:
    with pytest.raises(ValidationError) as rejected:
        bucket_version(floor_micros=0, cap_micros=2**63)

    assert sorted(error["loc"][0] for error in rejected.value.errors()) == ["cap_threshold_micros"]


def test_the_extreme_bounds_the_contract_accepts_round_trip_through_insert(
    scratch_db: Any, market_factory: Any
) -> None:
    market_id = market_factory()
    version = bucket_version(floor_micros=INT64_MIN, cap_micros=INT64_MAX)

    with scratch_db.connection() as conn:
        result = write_market_version(
            conn,
            market_id=market_id,
            version=version,
            claim_hash=claim_of(version),
            clause_hash=CLAUSE_HASH,
            ts_recv_ms=TS,
        )
        rows = rows_for(conn, market_id)

    assert result is VersionWrite.INSERTED
    assert [(row["threshold_micros"], row["cap_threshold_micros"]) for row in rows] == [
        (INT64_MIN, INT64_MAX)
    ]
