import ast
import contextlib
import os
import re
import subprocess
from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import sql

from pme.contracts.enums import BookStatus
from pme.store.partitions import (
    LOCK_KEY,
    PARTITIONED,
    Interval,
    PartitionedTable,
    child_name,
    create_partition_sql,
    detach_sql,
    drop_sql,
    is_child_name,
    is_partition_child,
    partition_maintenance,
    partition_start,
    plan_window,
)
from pme.store.schema import metadata

REPO_ROOT = Path(__file__).resolve().parents[2]
VERSIONS = REPO_ROOT / "alembic" / "versions"
BUSINESS_TABLES = ("raw_segment", "book_snapshot_index", "trade", "resolution")

INSERT_TRADE = (
    "INSERT INTO trade (dt, venue, market_id, outcome_index, price_micros, qty_micros, "
    "qty_basis, taker_side, ts_recv_ms, venue_trade_id) "
    "VALUES (%s, 'kalshi', 'qa_market', %s, %s, 1000000, 'contract', 'buy', %s, %s)"
)
INSERT_RAW_SEGMENT = (
    "INSERT INTO raw_segment (dt, venue, channel, sha256, object_key, byte_size, row_count) "
    "VALUES (%s, 'kalshi', 'orderbook_delta', %s, %s, 1, 1)"
)
INSERT_SNAPSHOT = (
    "INSERT INTO book_snapshot_index (dt, venue, market_id, seq_or_hash, ts_recv_ms, status, "
    "source, object_key) VALUES (%s, 'polymarket', 'qa_market', %s, %s, 'LIVE', 'DELTA', 'k')"
)
INSERT_RESOLUTION = (
    "INSERT INTO resolution (dt, venue, market_id, observed_at_ms, status, payouts_micro_usdc) "
    "VALUES (%s, 'kalshi', 'qa_market', %s, 'FINAL', %s)"
)
INSERT_BOOK_HEAD = (
    "INSERT INTO book_head (venue, market_id, status, ts_recv_ms, source) "
    "VALUES ('kalshi', 'qa_market', %s, 1, 'KEYFRAME')"
)
INSERT_MARKET = (
    "INSERT INTO market (market_id, venue, venue_market_id, market_type, group_role, status, "
    "group_cardinality) "
    "VALUES ('qa_market', 'kalshi', 'QA1', 'binary', 'MEMBER', 'ACTIVE', 2) "
    "ON CONFLICT (market_id) DO NOTHING"
)
INSERT_VERSION = (
    "INSERT INTO market_version (market_id, valid, claim_hash, clause_hash, market_type, "
    "group_role, comparator, time_basis, tick_micros) "
    "VALUES ('qa_market', %s::tstzrange, %s, 'v1:" + "a" * 64 + "', 'binary', 'MEMBER', 'EQ', "
    "'instant', 10000)"
)


def execute(conn: psycopg.Connection[Any], statement: Any, params: Any = None) -> Any:
    # pi-lens-ignore: python-sql-injection
    return conn.execute(statement, params) if params is not None else conn.execute(statement)


def attached(conn: psycopg.Connection[Any], table: str) -> tuple[str, ...]:
    rows = conn.execute(
        "SELECT child.relname FROM pg_inherits AS i "
        "JOIN pg_class AS child ON child.oid = i.inhrelid "
        "JOIN pg_class AS parent ON parent.oid = i.inhparent "
        "WHERE parent.oid = to_regclass(%s) ORDER BY child.relname",
        (table,),
    ).fetchall()
    return tuple(str(row[0]) for row in rows)


def snapshot(database: Any) -> dict[str, tuple[str, ...]]:
    with database.connection() as conn:
        return {table: attached(conn, table) for table in BUSINESS_TABLES}


def detach_and_drop(conn: psycopg.Connection[Any], parent: str, child: str) -> None:
    if child in attached(conn, parent):
        # pi-lens-ignore: python-sql-injection
        execute(
            conn,
            sql.SQL("ALTER TABLE {} DETACH PARTITION {}").format(
                sql.Identifier(parent), sql.Identifier(child)
            ),
        )
    # pi-lens-ignore: python-sql-injection
    execute(conn, sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(child)))


@contextlib.contextmanager
def restored(database: Any) -> Iterator[None]:
    before = snapshot(database)
    try:
        yield
    finally:
        after = snapshot(database)
        with database.connection() as conn:
            for table in BUSINESS_TABLES:
                for child in set(after[table]) - set(before[table]):
                    detach_and_drop(conn, table, child)


def create_child(database: Any, table: str, when: date) -> date:
    start: date = partition_start(table, when)
    with database.connection() as conn:
        if child_name(table, start) not in attached(conn, table):
            execute(conn, create_partition_sql(table, start))
    return start


def latest_start(conn: psycopg.Connection[Any], table: str) -> date:
    names = attached(conn, table)
    assert names, f"{table} has no child, so there is no window to extend"
    pattern = re.compile(rf"{table}_(\d{{4}})_(\d{{2}})_(\d{{2}})$")
    starts = [date(int(m[1]), int(m[2]), int(m[3])) for m in map(pattern.fullmatch, names) if m]
    assert starts, f"no daily child name parsed for {table}: {names}"
    return max(starts)


def seed_window(database: Any) -> date:
    with database.connection() as conn:
        if not attached(conn, "trade"):
            partition_maintenance(conn, now=date(2027, 1, 1))
        return latest_start(conn, "trade")


def cli(database: Any, *args: str) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "POSTGRES_DSN": database.dsn}
    env.setdefault("CONFLATION_INTERVAL_MS_KALSHI", "1000")
    env.setdefault("LADDER_CLIP_MICROS", "1000000")
    env.setdefault("LADDER_CLIP_BASIS", "contract")
    env.setdefault("FILL_RISK_MICROS", "5000")
    env.setdefault("OPPORTUNITY_DECAY_FLOOR_MICROS", "1000")
    env.setdefault("API_STATIC_TOKEN", "test-static-token")
    return subprocess.run(
        ["uv", "run", "python", "-m", "pme.store.partitions", *args],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )


@pytest.mark.integration
@pytest.mark.postgres
def test_the_cli_creates_the_next_child(scratch_db: Any) -> None:
    with restored(scratch_db):
        now = seed_window(scratch_db)
        target = child_name("trade", now + timedelta(days=1))
        result = cli(scratch_db, "--now", now.isoformat())
        assert result.returncode == 0, result.stdout + result.stderr
        assert "skipped=False" in result.stdout, result.stdout
        with scratch_db.connection() as conn:
            assert target in attached(conn, "trade"), result.stdout


@contextlib.contextmanager
def held_lock(database: Any) -> Iterator[date]:
    now = seed_window(database)
    with database.connection(autocommit=False) as blocker:
        held = blocker.execute(
            "SELECT pg_try_advisory_xact_lock(hashtext(%s))", (LOCK_KEY,)
        ).fetchone()
        assert held == (True,), "the blocker did not acquire the maintenance lock"
        try:
            yield now
        finally:
            blocker.rollback()


@pytest.mark.integration
@pytest.mark.postgres
def test_a_held_advisory_lock_makes_the_run_skip_without_ddl(scratch_db: Any) -> None:
    with restored(scratch_db), held_lock(scratch_db) as now:
        before = snapshot(scratch_db)
        with scratch_db.connection() as runner:
            skipped = partition_maintenance(runner, now=now)
        assert skipped.skipped is True
        assert (skipped.created, skipped.dropped, skipped.analyzed) == ((), (), ())
        assert snapshot(scratch_db) == before
    with scratch_db.connection() as runner:
        after = partition_maintenance(runner, now=now)
    assert after.skipped is False
    assert after.created != (), "the run after the lock was released created nothing"


@pytest.mark.integration
@pytest.mark.postgres
def test_a_skipped_run_exits_zero_from_the_cli(scratch_db: Any) -> None:
    with restored(scratch_db), held_lock(scratch_db) as now:
        result = cli(scratch_db, "--now", (now + timedelta(days=1)).isoformat())
    assert result.returncode == 0, result.stdout + result.stderr
    assert "skipped=True" in result.stdout, result.stdout
    with scratch_db.connection() as conn:
        assert child_name("trade", now + timedelta(days=1)) not in attached(conn, "trade")


def test_a_child_name_with_no_placeable_date_is_fenced_ignored_and_cannot_be_detached() -> None:
    assert is_partition_child("trade_2026_13_01") is True
    window = plan_window("trade", date(2026, 3, 2), ["trade_2026_13_01", "trade_2026_03_02"])
    assert window.create == (date(2026, 3, 3),)
    assert window.drop == ()
    with pytest.raises(ValueError, match="not a partition child"):
        detach_sql("trade_2026_13_01")
    with pytest.raises(ValueError, match="not a partition child"):
        drop_sql("trade_2026_13_01")


@pytest.mark.integration
@pytest.mark.postgres
def test_a_squatted_child_name_fails_loudly_and_rolls_back(scratch_db: Any) -> None:
    with restored(scratch_db):
        now = seed_window(scratch_db) + timedelta(days=1)
        squatted = child_name("trade", now)
        witness = child_name("book_snapshot_index", now)
        with scratch_db.connection() as conn:
            assert squatted not in attached(conn, "trade")
            assert witness not in attached(conn, "book_snapshot_index")
            # pi-lens-ignore: python-sql-injection
            execute(
                conn,
                sql.SQL("CREATE TABLE {} (dt date NOT NULL, marker text)").format(
                    sql.Identifier(squatted)
                ),
            )
        before = snapshot(scratch_db)
        with scratch_db.connection() as runner:
            with pytest.raises(psycopg.errors.DuplicateTable) as rejected:
                partition_maintenance(runner, now=now)
            assert rejected.value.sqlstate == "42P07"
            assert squatted in str(rejected.value)
        after = snapshot(scratch_db)
        assert squatted not in after["trade"]
        assert witness not in after["book_snapshot_index"], "the failed run left DDL committed"
        assert after == before, "a failed run changed the catalog"
        with scratch_db.connection() as conn:
            still_there = conn.execute("SELECT to_regclass(%s)", (squatted,)).fetchone()
            assert still_there[0] is not None
            assert squatted not in attached(conn, "trade")
            rows = execute(
                conn, sql.SQL("SELECT count(marker) FROM {}").format(sql.Identifier(squatted))
            ).fetchone()
            assert rows[0] == 0
        with scratch_db.connection() as conn:
            # pi-lens-ignore: python-sql-injection
            execute(conn, sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(squatted)))


@pytest.mark.integration
@pytest.mark.postgres
def test_an_attached_child_with_an_impossible_date_name_is_fenced(scratch_db: Any) -> None:
    assert is_partition_child("trade_2026_13_01") is True
    assert is_child_name("trade", "trade_2026_13_01") is True
    with scratch_db.connection() as conn:
        # pi-lens-ignore: python-sql-injection
        execute(
            conn,
            "CREATE TABLE trade_2026_13_01 PARTITION OF trade "
            "FOR VALUES FROM ('2026-06-01') TO ('2026-07-01')",
        )
        execute(conn, INSERT_TRADE, (date(2026, 6, 1), 0, 450000, 1, "qa_impossible"))
    try:
        check = scratch_db.alembic("check")
        assert check.returncode == 0, check.stdout + check.stderr
    finally:
        with scratch_db.connection() as conn:
            detach_and_drop(conn, "trade", "trade_2026_13_01")


@pytest.mark.integration
@pytest.mark.postgres
def test_alembic_check_is_empty_with_children_for_all_four_parents_and_after_a_drop(
    scratch_db: Any,
) -> None:
    with restored(scratch_db):
        created = {
            table: create_child(scratch_db, table, date(2027, 1, 5)) for table in BUSINESS_TABLES
        }
        with scratch_db.connection() as conn:
            for table, start in created.items():
                assert child_name(table, start) in attached(conn, table)
        empty = scratch_db.alembic("check")
        assert empty.returncode == 0, empty.stdout + empty.stderr

        traded = child_name("trade", created["trade"])
        with scratch_db.connection() as conn:
            detach_and_drop(conn, "trade", traded)
            assert traded not in attached(conn, "trade")
        after_drop = scratch_db.alembic("check")
        assert after_drop.returncode == 0, after_drop.stdout + after_drop.stderr


@pytest.mark.integration
@pytest.mark.postgres
def test_real_drift_is_still_reported_while_children_exist(scratch_db: Any) -> None:
    with restored(scratch_db):
        for table in BUSINESS_TABLES:
            create_child(scratch_db, table, date(2027, 2, 1))
        try:
            with scratch_db.connection() as conn:
                conn.execute("ALTER TABLE pipeline_check ADD COLUMN qa_drift_probe text")
                conn.execute("ALTER TABLE trade ADD COLUMN qa_drift_probe text")
            drift = scratch_db.alembic("check")
            output = drift.stdout + drift.stderr
            assert drift.returncode != 0, output
            assert "remove_column" in output, output
            assert "pipeline_check" in output and "'trade'" in output, output
        finally:
            with scratch_db.connection() as conn:
                conn.execute("ALTER TABLE trade DROP COLUMN IF EXISTS qa_drift_probe")
                conn.execute("ALTER TABLE pipeline_check DROP COLUMN IF EXISTS qa_drift_probe")


@pytest.mark.integration
@pytest.mark.postgres
def test_downgrade_base_with_populated_children_destroys_the_rows(scratch_db: Any) -> None:
    start = date(2027, 3, 1)
    for table in BUSINESS_TABLES:
        create_child(scratch_db, table, start)
    with scratch_db.connection() as conn:
        execute(conn, INSERT_TRADE, (start, 0, 450000, 1, "qa_downgrade"))
        assert conn.execute("SELECT count(*) FROM trade").fetchone()[0] >= 1
    try:
        down = scratch_db.alembic("downgrade", "base")
        assert down.returncode == 0, down.stdout + down.stderr
        with scratch_db.connection() as conn:
            tables = conn.execute(
                "SELECT relname FROM pg_class WHERE relkind IN ('r', 'p') "
                "AND relnamespace = 'public'::regnamespace"
            ).fetchall()
            assert tuple(sorted(str(row[0]) for row in tables)) == ("alembic_version",)
            extensions = conn.execute(
                "SELECT extname FROM pg_extension WHERE extname <> 'plpgsql'"
            ).fetchall()
            assert tuple(str(row[0]) for row in extensions) == ("btree_gist",)
    finally:
        up = scratch_db.alembic("upgrade", "head")
    assert up.returncode == 0, up.stdout + up.stderr
    with scratch_db.connection() as conn:
        for table in BUSINESS_TABLES:
            assert attached(conn, table) == ()
        assert conn.execute("SELECT count(*) FROM trade").fetchone()[0] == 0


@pytest.mark.integration
@pytest.mark.postgres
def test_a_hand_attached_child_blocks_the_whole_run(scratch_db: Any) -> None:
    with restored(scratch_db):
        now = seed_window(scratch_db)
        day = now + timedelta(days=1)
        squatted = f"trade_keep_{day:%Y%m%d}"
        with scratch_db.connection() as conn:
            bounds = (sql.Literal(day), sql.Literal(day + timedelta(days=1)))
            # pi-lens-ignore: python-sql-injection
            execute(
                conn,
                sql.SQL("CREATE TABLE {} PARTITION OF trade FOR VALUES FROM ({}) TO ({})").format(
                    sql.Identifier(squatted), *bounds
                ),
            )
        before = snapshot(scratch_db)
        try:
            with scratch_db.connection() as runner, pytest.raises(psycopg.Error) as aborted:
                partition_maintenance(runner, now=now)
            assert isinstance(aborted.value, psycopg.errors.InvalidObjectDefinition)
            assert aborted.value.sqlstate == "42P17"
            assert squatted in str(aborted.value)
            assert snapshot(scratch_db) == before, "a failed run left DDL committed"
        finally:
            with scratch_db.connection() as conn:
                detach_and_drop(conn, "trade", squatted)


@pytest.mark.integration
@pytest.mark.postgres
@pytest.mark.parametrize("failing", [False, True], ids=["INTRANS", "INERROR"])
def test_maintenance_refuses_a_connection_that_is_not_idle(scratch_db: Any, failing: bool) -> None:
    marker = "qa_commit_probe"
    with restored(scratch_db):
        assert_refused_until_idle(scratch_db, marker=marker, failing=failing)


def assert_refused_until_idle(scratch_db: Any, *, marker: str, failing: bool) -> None:
    now = seed_window(scratch_db)
    with scratch_db.connection() as cleanup:
        cleanup.execute("DELETE FROM pipeline_check WHERE check_name = %s", (marker,))
    try:
        with scratch_db.connection(autocommit=False) as caller:
            execute(
                caller,
                "INSERT INTO pipeline_check (check_name, partition_key, status, observed_at_ms) "
                "VALUES (%s, 'qa', 'OK', 1)",
                (marker,),
            )
            if failing:
                with pytest.raises(psycopg.errors.DivisionByZero):
                    caller.execute("SELECT 1 / 0")
            assert caller.info.transaction_status.name == ("INERROR" if failing else "INTRANS")
            before = snapshot(scratch_db)
            with pytest.raises(ValueError, match="idle connection") as refused:
                partition_maintenance(caller, now=now)
            assert caller.info.transaction_status.name in str(refused.value)
            assert snapshot(scratch_db) == before
            with scratch_db.connection() as foreign:
                unseen = foreign.execute(
                    "SELECT count(*) FROM pipeline_check WHERE check_name = %s", (marker,)
                ).fetchone()
                assert unseen[0] == 0, "the refused call published the caller's row"
            caller.rollback()
        with scratch_db.connection() as fresh:
            rows = fresh.execute(
                "SELECT count(*) FROM pipeline_check WHERE check_name = %s", (marker,)
            ).fetchone()
            assert rows[0] == 0, "the caller's rollback did not discard its own row"
        with scratch_db.connection() as idle:
            result = partition_maintenance(idle, now=now)
            assert result.skipped is False
    finally:
        with scratch_db.connection() as cleanup:
            cleanup.execute("DELETE FROM pipeline_check WHERE check_name = %s", (marker,))


@pytest.mark.integration
@pytest.mark.postgres
def test_an_interval_above_retention_is_refused_before_any_ddl(
    scratch_db: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(PARTITIONED, "trade", PartitionedTable("trade", Interval.DAILY, lambda: 0))
    before = snapshot(scratch_db)
    with scratch_db.connection() as conn, pytest.raises(ValueError, match="trade"):
        partition_maintenance(conn, now=date(2027, 4, 1))
    assert snapshot(scratch_db) == before


@pytest.mark.integration
@pytest.mark.postgres
def test_raw_segment_idempotency_is_per_day_exactly(scratch_db: Any) -> None:
    digest = "a" * 64
    with restored(scratch_db):
        create_child(scratch_db, "raw_segment", date(2027, 5, 1))
        create_child(scratch_db, "raw_segment", date(2027, 6, 1))
        with scratch_db.connection() as conn:
            execute(conn, INSERT_RAW_SEGMENT, (date(2027, 5, 1), digest, "k1"))
            with pytest.raises(psycopg.errors.UniqueViolation) as rejected:
                execute(conn, INSERT_RAW_SEGMENT, (date(2027, 5, 1), digest, "k2"))
            assert rejected.value.sqlstate == "23505"
            execute(conn, INSERT_RAW_SEGMENT, (date(2027, 6, 1), digest, "k3"))
            rows = conn.execute(
                "SELECT count(*) FROM raw_segment WHERE sha256 = %s", (digest,)
            ).fetchone()
            assert rows[0] == 2


@pytest.mark.integration
@pytest.mark.postgres
def test_trade_trade_id_is_unique_within_a_day_and_not_across_days(scratch_db: Any) -> None:
    with restored(scratch_db):
        create_child(scratch_db, "trade", date(2027, 7, 1))
        create_child(scratch_db, "trade", date(2027, 7, 2))
        with scratch_db.connection() as conn:
            execute(conn, INSERT_TRADE, (date(2027, 7, 1), 0, 450000, 1, "qa_dup"))
            with pytest.raises(psycopg.errors.UniqueViolation) as rejected:
                execute(conn, INSERT_TRADE, (date(2027, 7, 1), 0, 450000, 2, "qa_dup"))
            assert rejected.value.sqlstate == "23505"
            execute(conn, INSERT_TRADE, (date(2027, 7, 2), 0, 450000, 3, "qa_dup"))
            rows = conn.execute(
                "SELECT dt FROM trade WHERE venue_trade_id = 'qa_dup' ORDER BY dt"
            ).fetchall()
            assert tuple(row[0] for row in rows) == (date(2027, 7, 1), date(2027, 7, 2))


@pytest.mark.integration
@pytest.mark.postgres
def test_the_book_snapshot_key_binds_despite_the_default_conn_epoch(scratch_db: Any) -> None:
    with restored(scratch_db):
        create_child(scratch_db, "book_snapshot_index", date(2027, 8, 1))
        create_child(scratch_db, "book_snapshot_index", date(2027, 8, 2))
        with scratch_db.connection() as conn:
            execute(conn, INSERT_SNAPSHOT, (date(2027, 8, 1), "qa_seq", 1))
            with pytest.raises(psycopg.errors.UniqueViolation) as rejected:
                execute(conn, INSERT_SNAPSHOT, (date(2027, 8, 1), "qa_seq", 2))
            assert rejected.value.sqlstate == "23505"
            execute(conn, INSERT_SNAPSHOT, (date(2027, 8, 2), "qa_seq", 3))
            rows = conn.execute(
                "SELECT dt, conn_epoch FROM book_snapshot_index "
                "WHERE seq_or_hash = 'qa_seq' ORDER BY dt"
            ).fetchall()
            assert tuple((row[0], row[1]) for row in rows) == (
                (date(2027, 8, 1), 0),
                (date(2027, 8, 2), 0),
            )


@pytest.mark.integration
@pytest.mark.postgres
def test_resolution_payouts_and_book_head_status_are_refused_outside_the_contract(
    scratch_db: Any,
) -> None:
    with restored(scratch_db):
        create_child(scratch_db, "resolution", date(2027, 8, 1))
        with scratch_db.connection() as conn:
            with pytest.raises(psycopg.errors.CheckViolation) as empty:
                execute(conn, INSERT_RESOLUTION, (date(2027, 8, 1), 1, "{}"))
            assert empty.value.sqlstate == "23514"
            with pytest.raises(psycopg.errors.CheckViolation) as three:
                execute(conn, INSERT_RESOLUTION, (date(2027, 8, 1), 2, "{1000000,0,0}"))
            assert three.value.sqlstate == "23514"
            execute(conn, INSERT_RESOLUTION, (date(2027, 8, 1), 3, "{1000000,0}"))
            with pytest.raises(psycopg.errors.CheckViolation) as status:
                execute(conn, INSERT_BOOK_HEAD, ("BOGUS",))
            assert status.value.sqlstate == "23514"
            execute(conn, INSERT_BOOK_HEAD, ("LIVE",))
            assert (
                conn.execute(
                    "SELECT count(*) FROM book_head WHERE market_id = 'qa_market'"
                ).fetchone()[0]
                == 1
            )
        with scratch_db.connection() as conn:
            conn.execute("DELETE FROM book_head WHERE market_id = 'qa_market'")


@pytest.mark.integration
@pytest.mark.postgres
def test_market_version_refuses_malformed_and_inclusive_ranges(scratch_db: Any) -> None:
    with scratch_db.connection() as conn:
        execute(conn, INSERT_MARKET)
        try:
            for malformed in ("[]", "(]"):
                with pytest.raises(psycopg.errors.InvalidTextRepresentation) as bad:
                    execute(conn, INSERT_VERSION, (malformed, f"qa_{malformed}"))
                assert bad.value.sqlstate == "22P02"
            with pytest.raises(psycopg.errors.CheckViolation) as inclusive:
                execute(conn, INSERT_VERSION, ("[2027-01-01,2027-02-01]", "qa_inclusive"))
            assert inclusive.value.sqlstate == "23514"
            execute(conn, INSERT_VERSION, ("[2027-01-01,)", "qa_open"))
            assert (
                conn.execute(
                    "SELECT count(*) FROM market_version WHERE market_id = 'qa_market'"
                ).fetchone()[0]
                == 1
            )
        finally:
            conn.execute("DELETE FROM market_version WHERE market_id = 'qa_market'")
            conn.execute("DELETE FROM market WHERE market_id = 'qa_market'")


@pytest.mark.integration
@pytest.mark.postgres
def test_an_integer_column_rounds_a_float_binding_without_an_error(scratch_db: Any) -> None:
    with restored(scratch_db):
        create_child(scratch_db, "trade", date(2027, 9, 1))
        with scratch_db.connection() as conn:
            execute(conn, INSERT_TRADE, (date(2027, 9, 1), 1.5, 450000.7, 1, "qa_float"))
            row = conn.execute(
                "SELECT outcome_index, price_micros FROM trade WHERE venue_trade_id = 'qa_float'"
            ).fetchone()
            assert row == (2, 450001)


@pytest.mark.integration
@pytest.mark.postgres
def test_no_float_numeric_or_json_column_in_the_live_catalog(scratch_db: Any) -> None:
    forbidden = ("numeric", "real", "double precision", "json", "jsonb", "money")
    with scratch_db.connection() as conn:
        rows = conn.execute(
            "SELECT table_name, column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = 'public' AND table_name = ANY(%s) AND data_type = ANY(%s) "
            "ORDER BY table_name, column_name",
            (sorted(metadata.tables), list(forbidden)),
        ).fetchall()
    assert [tuple(row) for row in rows] == []


def live_check_values(conn: psycopg.Connection[Any], table: str, column: str) -> set[str]:
    row = conn.execute(
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
        "WHERE conname = %s AND conrelid = %s::regclass AND contype = 'c'",
        (f"{table}_{column}_check", table),
    ).fetchone()
    assert row is not None, f"{table} has no live CHECK named {table}_{column}_check"
    return set(re.findall(r"'([^']*)'", str(row[0])))


@pytest.mark.integration
@pytest.mark.postgres
def test_the_enum_drift_comparison_can_fail(scratch_db: Any) -> None:
    with scratch_db.connection() as conn:
        live = live_check_values(conn, "book_head", "status")
    expected = {member.value for member in BookStatus}
    assert live == expected
    assert live != expected | {"BOGUS"}
    assert live != expected - {"LIVE"}
    assert live - {"LIVE"} != expected


def gate_offenders(source: str) -> tuple[int, list[str]]:
    destinations = set(metadata.tables)
    calls = 0
    offenders: list[str] = []
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Call):
            continue
        parts: list[str] = []
        current: ast.expr = node.func
        while isinstance(current, ast.Attribute):
            parts.append(current.attr)
            current = current.value
        if isinstance(current, ast.Name):
            parts.append(current.id)
        name = ".".join(reversed(parts))
        if name not in {"op.drop_table", "op.drop_column"} or not node.args:
            continue
        first = node.args[0]
        if not (isinstance(first, ast.Constant) and isinstance(first.value, str)):
            continue
        calls += 1
        if first.value not in destinations:
            offenders.append(first.value)
    return calls, offenders


def test_the_source_gate_lets_op_execute_and_non_literal_first_arguments_through() -> None:
    assert gate_offenders('op.drop_table("trade_2026_03_02")') == (1, ["trade_2026_03_02"])
    assert gate_offenders('op.drop_table("market_version")') == (1, [])
    assert gate_offenders('op.execute("DROP TABLE trade_2026_03_02")') == (0, [])
    assert gate_offenders('op.drop_table(sa.table("trade_2026_03_02"))') == (0, [])
    assert gate_offenders("op.drop_table(names.pop())") == (0, [])

    calls = 0
    for path in sorted(VERSIONS.glob("*.py")):
        seen, offenders = gate_offenders(path.read_text(encoding="utf-8"))
        calls += seen
        assert offenders == [], f"{path.name}: {offenders}"
    assert calls > 0, "no revision makes a literal drop call, so the gate proves nothing"
