"""Independent QA pass over Phase 4 (anchor Phase 4 lines 572-589; plan Tasks 1-7).

Written by the QA agent from the anchor and the plan, not from the implementation. It
reuses the session `scratch_db` fixture from `tests/store/conftest.py` and changes no
production code. No case is `xfail` or `skip`: every assertion here states behaviour the
anchor or the plan requires and the implementation now delivers.

The three defects this file originally pinned as failures are closed, and each has a case
that states the fixed requirement so a regression turns it red:

* QA-1 — a relation squatting on a child name aborts the run with `42P07` instead of the
  run reporting a partition it never attached (`create_partition_sql` has no
  `IF NOT EXISTS`). See `test_a_squatted_child_name_fails_loudly_and_rolls_back`.
* QA-2 — the autogenerate fence is the child name *shape*, with no calendar validity, so a
  live `trade_2026_13_01` is fenced and `alembic check` stays empty. See
  `test_an_attached_child_with_an_impossible_date_name_is_fenced`.
* QA-3 — `partition_maintenance` refuses a connection that is not `IDLE`, instead of
  committing the caller's open transaction. See
  `test_maintenance_refuses_a_connection_that_is_not_idle`.

Cases the existing suite already covers, and this file therefore does not repeat:
`upgrade head` twice, the window boundary at exactly `now - retention` through
`plan_window`, the skipped-month refill, `retention is None` never dropping, the gap older
than retention, the `lock_timeout` `55P03` abort, and the enum drift comparison against the
live catalog.
"""

from __future__ import annotations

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
    "INSERT INTO market (market_id, venue, venue_market_id, market_type, group_role, status) "
    "VALUES ('qa_market', 'kalshi', 'QA1', 'binary', 'MEMBER', 'ACTIVE') "
    "ON CONFLICT (market_id) DO NOTHING"
)
INSERT_VERSION = (
    "INSERT INTO market_version (market_id, valid, claim_hash, market_type, group_role, "
    "comparator, time_basis, tick_micros) "
    "VALUES ('qa_market', %s::tstzrange, %s, 'binary', 'MEMBER', 'EQ', 'instant', 10000)"
)


# --- helpers ---------------------------------------------------------------------------


def _exec(conn: psycopg.Connection[Any], statement: Any, params: Any = None) -> Any:
    """One execute chokepoint, so the cast and the lint note live here and not at 40 sites.

    Two shapes arrive: parameterized statements (`INSERT ... VALUES (%s, %s)` with a tuple)
    and the registry emitters' output, which composes a frozen table name with `Identifier`
    and a `date` with `Literal` (`pme.store.partitions`). `psycopg` types `execute` to
    accept only `LiteralString` or `Composable`; the cast states that guarantee once.
    """
    # pi-lens-ignore: python-sql-injection
    return conn.execute(statement, params) if params is not None else conn.execute(statement)


def _attached(conn: psycopg.Connection[Any], table: str) -> tuple[str, ...]:
    """Attached children of one parent, sorted, read from the catalog."""
    rows = conn.execute(
        "SELECT child.relname FROM pg_inherits AS i "
        "JOIN pg_class AS child ON child.oid = i.inhrelid "
        "JOIN pg_class AS parent ON parent.oid = i.inhparent "
        "WHERE parent.oid = to_regclass(%s) ORDER BY child.relname",
        (table,),
    ).fetchall()
    return tuple(str(row[0]) for row in rows)


def _snapshot(database: Any) -> dict[str, tuple[str, ...]]:
    with database.connection() as conn:
        return {table: _attached(conn, table) for table in BUSINESS_TABLES}


def _detach_and_drop(conn: psycopg.Connection[Any], parent: str, child: str) -> None:
    """Detach then drop one child, whatever its name — including a hand-made one.

    The identifiers are a registry parent name and a name read back from `pg_inherits`;
    both are quoted with `Identifier`.
    """
    if child in _attached(conn, parent):
        # pi-lens-ignore: python-sql-injection
        _exec(
            conn,
            sql.SQL("ALTER TABLE {} DETACH PARTITION {}").format(
                sql.Identifier(parent), sql.Identifier(child)
            ),
        )
    # pi-lens-ignore: python-sql-injection
    _exec(conn, sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(child)))


@contextlib.contextmanager
def restored(database: Any) -> Iterator[None]:
    """Drop every child this block created, leaving the session database as it was found.

    `scratch_db` is session-scoped, so a child left behind breaks the *next* test's exact
    catalog assertion rather than this one's.
    """
    before = _snapshot(database)
    try:
        yield
    finally:
        after = _snapshot(database)
        with database.connection() as conn:
            for table in BUSINESS_TABLES:
                for child in set(after[table]) - set(before[table]):
                    _detach_and_drop(conn, table, child)


def _create_child(database: Any, table: str, when: date) -> date:
    """Create the child holding `when` if it is missing; return its normalized start.

    Asked first rather than left to the statement: `create_partition_sql` no longer emits
    `IF NOT EXISTS` (QA-1), so creating an existing child now raises `42P07`. That refusal
    is the fix; this helper is a fixture, not the runner.
    """
    start: date = partition_start(table, when)
    with database.connection() as conn:
        if child_name(table, start) not in _attached(conn, table):
            _exec(conn, create_partition_sql(table, start))
    return start


def _latest_start(conn: psycopg.Connection[Any], table: str) -> date:
    """The start date of the newest attached child of a daily parent, parsed from its name."""
    names = _attached(conn, table)
    assert names, f"{table} has no child, so there is no window to extend"
    pattern = re.compile(rf"{table}_(\d{{4}})_(\d{{2}})_(\d{{2}})$")
    starts = [date(int(m[1]), int(m[2]), int(m[3])) for m in map(pattern.fullmatch, names) if m]
    assert starts, f"no daily child name parsed for {table}: {names}"
    return max(starts)


def _seed_window(database: Any) -> date:
    """The newest `trade` child's day, seeding one window first when the database is empty.

    Seeding only when empty keeps the create span two days wide: on a database that other
    tests have already maintained, `min(existing)` is months back and a run would create
    the whole gap.
    """
    with database.connection() as conn:
        if not _attached(conn, "trade"):
            partition_maintenance(conn, now=date(2027, 1, 1))
        return _latest_start(conn, "trade")


def _cli(database: Any, *args: str) -> subprocess.CompletedProcess[str]:
    """`uv run python -m pme.store.partitions`, the path Phase 18 runs as an op."""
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


# --- 1. the CLI path, and the silent skip ---------------------------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_the_cli_creates_the_next_child(scratch_db: Any) -> None:
    """The deploy path is a process, so it is exercised as one.

    `--now` is the newest attached child's day, so the run has one or two days to create:
    the assertion is the child's presence, not a count that depends on whatever window the
    previous tests left behind.
    """
    with restored(scratch_db):
        now = _seed_window(scratch_db)
        target = child_name("trade", now + timedelta(days=1))
        result = _cli(scratch_db, "--now", now.isoformat())
        assert result.returncode == 0, result.stdout + result.stderr
        assert "skipped=False" in result.stdout, result.stdout
        with scratch_db.connection() as conn:
            assert target in _attached(conn, "trade"), result.stdout


@pytest.mark.integration
@pytest.mark.postgres
def test_a_held_advisory_lock_makes_the_run_skip_without_ddl(scratch_db: Any) -> None:
    """D-P4-03: a second concurrent runner returns `skipped=True` and touches nothing.

    The lock is taken on a second connection with the same key the function uses, so this
    is the real contention path, not a mock. The run after the release succeeds on a fresh
    connection, which is what proves the skip was the lock and not an error.
    """
    with restored(scratch_db):
        now = _seed_window(scratch_db)
        with scratch_db.connection(autocommit=False) as blocker:
            held = blocker.execute(
                "SELECT pg_try_advisory_xact_lock(hashtext(%s))", (LOCK_KEY,)
            ).fetchone()
            assert held == (True,), "the blocker did not acquire the maintenance lock"
            try:
                before = _snapshot(scratch_db)
                with scratch_db.connection() as runner:
                    skipped = partition_maintenance(runner, now=now)
                assert skipped.skipped is True
                assert (skipped.created, skipped.dropped, skipped.analyzed) == ((), (), ())
                assert _snapshot(scratch_db) == before
            finally:
                blocker.rollback()
        with scratch_db.connection() as runner:
            after = partition_maintenance(runner, now=now)
        assert after.skipped is False
        assert after.created != (), "the run after the lock was released created nothing"


@pytest.mark.integration
@pytest.mark.postgres
def test_a_skipped_run_exits_zero_from_the_cli(scratch_db: Any) -> None:
    """Observed, and the reason this is a finding: a skipped deploy op looks like a success.

    D-P4-03 makes a contended run a silent no-op, and `main()` returns 0 for it. A deploy
    that reads only the exit code cannot tell "nothing to do" from "another runner held the
    lock and died before creating today's partition", which is the state the anchor's
    Phase 18 note calls a failed deploy.
    """
    with restored(scratch_db):
        now = _seed_window(scratch_db)
        with scratch_db.connection(autocommit=False) as blocker:
            blocker.execute("SELECT pg_try_advisory_xact_lock(hashtext(%s))", (LOCK_KEY,))
            try:
                result = _cli(scratch_db, "--now", (now + timedelta(days=1)).isoformat())
            finally:
                blocker.rollback()
        assert result.returncode == 0, result.stdout + result.stderr
        assert "skipped=True" in result.stdout, result.stdout
        with scratch_db.connection() as conn:
            assert child_name("trade", now + timedelta(days=1)) not in _attached(conn, "trade")


def test_plan_window_ignores_a_child_name_with_no_placeable_date() -> None:
    """`plan_window` and the fence answer different questions, and the split is deliberate.

    `trade_2026_13_01` is a child for fencing — PostgreSQL let it be attached, so autogenerate
    must not propose dropping it — but no bounds can be computed from a thirteenth month, so
    planning ignores it and does not list it for a create or a drop. Metadata only: no
    database, no marker.
    """
    assert is_partition_child("trade_2026_13_01") is True
    window = plan_window("trade", date(2026, 3, 2), ["trade_2026_13_01", "trade_2026_03_02"])
    assert window.create == (date(2026, 3, 3),)
    assert window.drop == ()


@pytest.mark.integration
@pytest.mark.postgres
def test_a_fenced_child_with_no_placeable_date_cannot_be_detached(scratch_db: Any) -> None:
    """Residual, reported as Low: the emitters gate on a placeable date, the fence does not.

    `detach_sql` / `drop_sql` resolve the parent through `_child_start`, so a name
    `is_partition_child` accepts raises `ValueError` instead of producing the statement. No
    production path reaches it today (`partition_maintenance` drops only what it plans), but
    an ops script calling `detach_sql` on a hand-named child cannot drop it, and the
    docstring there says "fence-gated", which understates the stricter test.
    """
    assert is_partition_child("trade_2026_13_01") is True
    with pytest.raises(ValueError, match="not a partition child"):
        detach_sql("trade_2026_13_01")
    with pytest.raises(ValueError, match="not a partition child"):
        drop_sql("trade_2026_13_01")


# --- 2. a create that cannot attach fails loudly (QA-1, closed) -------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_a_squatted_child_name_fails_loudly_and_rolls_back(scratch_db: Any) -> None:
    """QA-1: a relation squatting on a child's name must abort the run, not be reported.

    Reproduced by pre-creating a plain table under a free child name — the shape a
    `DETACH PARTITION` without its `DROP`, a partial restore, or a hand-made table leaves.
    `create_partition_sql` emits no `IF NOT EXISTS`, so PostgreSQL refuses with `42P07`
    instead of attaching nothing silently, and the run's one transaction rolls back. The
    rollback is proved across parents: a `book_snapshot_index` create issued before
    `trade`'s is gone too.
    """
    with restored(scratch_db):
        now = _seed_window(scratch_db) + timedelta(days=1)
        squatted = child_name("trade", now)
        witness = child_name("book_snapshot_index", now)
        with scratch_db.connection() as conn:
            assert squatted not in _attached(conn, "trade")
            assert witness not in _attached(conn, "book_snapshot_index")
            # pi-lens-ignore: python-sql-injection
            _exec(
                conn,
                sql.SQL("CREATE TABLE {} (dt date NOT NULL, marker text)").format(
                    sql.Identifier(squatted)
                ),
            )
        before = _snapshot(scratch_db)
        with scratch_db.connection() as runner:
            with pytest.raises(psycopg.errors.DuplicateTable) as rejected:
                partition_maintenance(runner, now=now)
            # 42P07 `duplicate_table`: the name is taken and the run cannot attach it.
            assert rejected.value.sqlstate == "42P07"
            assert squatted in str(rejected.value)
        after = _snapshot(scratch_db)
        # Nothing attached for that date, on either parent, and nothing else moved.
        assert squatted not in after["trade"]
        assert witness not in after["book_snapshot_index"], "the failed run left DDL committed"
        assert after == before, "a failed run changed the catalog"
        # The squatter is untouched: still there, still not a partition, still its own table.
        with scratch_db.connection() as conn:
            still_there = conn.execute("SELECT to_regclass(%s)", (squatted,)).fetchone()
            assert still_there[0] is not None
            assert squatted not in _attached(conn, "trade")
            rows = _exec(
                conn, sql.SQL("SELECT count(marker) FROM {}").format(sql.Identifier(squatted))
            ).fetchone()
            assert rows[0] == 0
        # The squatter is not an attached child, so `restored` cannot drop it.
        with scratch_db.connection() as conn:
            # pi-lens-ignore: python-sql-injection
            _exec(conn, sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(squatted)))


# --- 3. the autogenerate fence, both directions ----------------------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_an_attached_child_with_an_impossible_date_name_is_fenced(scratch_db: Any) -> None:
    """Anchor acceptance 4: autogenerate must not propose dropping a live partition child.

    QA-2, closed: the fence is the name shape and nothing else. `trade_2026_13_01` matches
    `trade`'s daily pattern although `date(2026, 13, 1)` does not exist, and it is a real,
    attached, populated partition, so `is_partition_child` must say True and `alembic check`
    must be empty. Before the fix, calendar validity leaked into the fence and this same
    state produced `remove_table`.
    """
    assert is_partition_child("trade_2026_13_01") is True
    assert is_child_name("trade", "trade_2026_13_01") is True
    with scratch_db.connection() as conn:
        # pi-lens-ignore: python-sql-injection
        _exec(
            conn,
            "CREATE TABLE trade_2026_13_01 PARTITION OF trade "
            "FOR VALUES FROM ('2026-06-01') TO ('2026-07-01')",
        )
        _exec(conn, INSERT_TRADE, (date(2026, 6, 1), 0, 450000, 1, "qa_impossible"))
    try:
        check = scratch_db.alembic("check")
        assert check.returncode == 0, check.stdout + check.stderr
    finally:
        with scratch_db.connection() as conn:
            _detach_and_drop(conn, "trade", "trade_2026_13_01")


@pytest.mark.integration
@pytest.mark.postgres
def test_alembic_check_is_empty_with_children_for_all_four_parents_and_after_a_drop(
    scratch_db: Any,
) -> None:
    """Acceptance 4 at full width: every parent has a child, then one child is dropped.

    The existing suite covers two parents. This covers the registry — including the child
    indexes PostgreSQL clones per partition, which are reflected too — and the state after a
    drop, where the child is gone and the parent must still match the metadata.
    """
    with restored(scratch_db):
        created = {
            table: _create_child(scratch_db, table, date(2027, 1, 5)) for table in BUSINESS_TABLES
        }
        with scratch_db.connection() as conn:
            for table, start in created.items():
                assert child_name(table, start) in _attached(conn, table)
        empty = scratch_db.alembic("check")
        assert empty.returncode == 0, empty.stdout + empty.stderr

        traded = child_name("trade", created["trade"])
        with scratch_db.connection() as conn:
            _detach_and_drop(conn, "trade", traded)
            assert traded not in _attached(conn, "trade")
        after_drop = scratch_db.alembic("check")
        assert after_drop.returncode == 0, after_drop.stdout + after_drop.stderr


@pytest.mark.integration
@pytest.mark.postgres
def test_real_drift_is_still_reported_while_children_exist(scratch_db: Any) -> None:
    """The fence must not hide drift: an untracked column on a plain table and on a
    partitioned parent is reported by `alembic check` with the children in place."""
    with restored(scratch_db):
        for table in BUSINESS_TABLES:
            _create_child(scratch_db, table, date(2027, 2, 1))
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


# --- 4. forward and backward with populated children -----------------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_downgrade_base_with_populated_children_destroys_the_rows(scratch_db: Any) -> None:
    """`downgrade base` with a populated child exits 0, drops children with the parent,
    keeps `btree_gist`, and re-upgrades to a head whose parents have no children.

    Recorded because a downgrade is destructive and unguarded: nothing refuses it, nothing
    counts the rows it destroys, and the re-upgrade restores no partition at all.
    """
    start = date(2027, 3, 1)
    for table in BUSINESS_TABLES:
        _create_child(scratch_db, table, start)
    with scratch_db.connection() as conn:
        _exec(conn, INSERT_TRADE, (start, 0, 450000, 1, "qa_downgrade"))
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
            assert _attached(conn, table) == ()
        assert conn.execute("SELECT count(*) FROM trade").fetchone()[0] == 0


# --- 4b. two failure modes of the runner the plan does not name ------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_a_hand_attached_child_blocks_the_whole_run(scratch_db: Any) -> None:
    """A child the registry does not recognise is invisible to `_children`, so the run plans
    a partition for its range, PostgreSQL refuses the overlap, and the whole transaction
    rolls back — every table's creates and drops, not just `trade`'s.

    The run is atomic, which is the good half. The finding is that one hand-attached
    partition stops retention for the other three parents, and the message names only the
    overlap.
    """
    with restored(scratch_db):
        now = _seed_window(scratch_db)
        day = now + timedelta(days=1)
        squatted = f"trade_keep_{day:%Y%m%d}"
        with scratch_db.connection() as conn:
            bounds = (sql.Literal(day), sql.Literal(day + timedelta(days=1)))
            # pi-lens-ignore: python-sql-injection
            _exec(
                conn,
                sql.SQL("CREATE TABLE {} PARTITION OF trade FOR VALUES FROM ({}) TO ({})").format(
                    sql.Identifier(squatted), *bounds
                ),
            )
        before = _snapshot(scratch_db)
        try:
            with scratch_db.connection() as runner, pytest.raises(psycopg.Error) as aborted:
                partition_maintenance(runner, now=now)
            # 42P17 `invalid_object_definition`: PostgreSQL reports the overlap on
            # `CREATE TABLE ... PARTITION OF`, observed on 14.23; the code is not
            # version-pinned the way 23505 is, so the class is asserted too.
            assert isinstance(aborted.value, psycopg.errors.InvalidObjectDefinition)
            assert aborted.value.sqlstate == "42P17"
            assert squatted in str(aborted.value)
            assert _snapshot(scratch_db) == before, "a failed run left DDL committed"
        finally:
            with scratch_db.connection() as conn:
                _detach_and_drop(conn, "trade", squatted)


@pytest.mark.integration
@pytest.mark.postgres
@pytest.mark.parametrize("failing", [False, True], ids=["INTRANS", "INERROR"])
def test_maintenance_refuses_a_connection_that_is_not_idle(scratch_db: Any, failing: bool) -> None:
    """QA-3, closed: a connection with its own open transaction is refused, not committed.

    `partition_maintenance` ends with `conn.commit()` because the `ANALYZE` must not share
    the DDL transaction, so the precondition is enforced rather than documented: anything
    other than `TransactionStatus.IDLE` raises `ValueError` naming the state, before the
    lock and before any DDL. Both non-idle states are covered — a live transaction
    (`INTRANS`) and one left failed by an earlier error (`INERROR`), which is the state a
    caller reaches after catching an exception without rolling back.

    What matters is the property, not the exception: the caller's uncommitted row stays its
    own. A second connection cannot see it, the caller can still `ROLLBACK`, and a run on an
    idle connection afterwards works.
    """
    marker = "qa_commit_probe"
    with restored(scratch_db):
        _assert_refused_until_idle(scratch_db, marker=marker, failing=failing)


def _assert_refused_until_idle(scratch_db: Any, *, marker: str, failing: bool) -> None:
    """The body of the QA-3 case, so the seeding it needs is inside one `restored` block."""
    now = _seed_window(scratch_db)
    with scratch_db.connection() as cleanup:
        cleanup.execute("DELETE FROM pipeline_check WHERE check_name = %s", (marker,))
    try:
        with scratch_db.connection(autocommit=False) as caller:
            _exec(
                caller,
                "INSERT INTO pipeline_check (check_name, partition_key, status) "
                "VALUES (%s, 'qa', 'OK')",
                (marker,),
            )
            if failing:
                # Leave the transaction aborted but open, the other non-idle state.
                with pytest.raises(psycopg.errors.DivisionByZero):
                    caller.execute("SELECT 1 / 0")
            assert caller.info.transaction_status.name == ("INERROR" if failing else "INTRANS")
            before = _snapshot(scratch_db)
            with pytest.raises(ValueError, match="idle connection") as refused:
                partition_maintenance(caller, now=now)
            assert caller.info.transaction_status.name in str(refused.value)
            # Refused before any DDL: the catalog did not move.
            assert _snapshot(scratch_db) == before
            # The row is the caller's: no other session can see it yet.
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
        # The same work succeeds once the connection is idle, so the refusal is the state.
        with scratch_db.connection() as idle:
            result = partition_maintenance(idle, now=now)
            assert result.skipped is False
    finally:
        with scratch_db.connection() as cleanup:
            cleanup.execute("DELETE FROM pipeline_check WHERE check_name = %s", (marker,))


# --- 5. the retention invariant refuses before any DDL ---------------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_an_interval_above_retention_is_refused_before_any_ddl(
    scratch_db: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Anchor line 258, "interval must be <= retention": the refusal costs no DDL and no lock.

    A `Settings` value cannot reach this: the daily floor is one day, the field is `ge=1`,
    and every monthly registry entry returns `None`. The guard is reachable only through a
    registry entry, which is what this injects.
    """
    monkeypatch.setitem(PARTITIONED, "trade", PartitionedTable("trade", Interval.DAILY, lambda: 0))
    before = _snapshot(scratch_db)
    with scratch_db.connection() as conn, pytest.raises(ValueError, match="trade"):
        partition_maintenance(conn, now=date(2027, 4, 1))
    assert _snapshot(scratch_db) == before


# --- 6. integrity: the keys and the per-day consequence --------------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_raw_segment_idempotency_is_per_day_exactly(scratch_db: Any) -> None:
    """Anchor lines 232-234: every `UNIQUE` on a `dt` table includes `dt`, so the same
    sha256 in one day is refused and the same sha256 in another day is accepted."""
    digest = "a" * 64
    with restored(scratch_db):
        _create_child(scratch_db, "raw_segment", date(2027, 5, 1))
        _create_child(scratch_db, "raw_segment", date(2027, 6, 1))
        with scratch_db.connection() as conn:
            _exec(conn, INSERT_RAW_SEGMENT, (date(2027, 5, 1), digest, "k1"))
            with pytest.raises(psycopg.errors.UniqueViolation) as rejected:
                _exec(conn, INSERT_RAW_SEGMENT, (date(2027, 5, 1), digest, "k2"))
            assert rejected.value.sqlstate == "23505"
            _exec(conn, INSERT_RAW_SEGMENT, (date(2027, 6, 1), digest, "k3"))
            rows = conn.execute(
                "SELECT count(*) FROM raw_segment WHERE sha256 = %s", (digest,)
            ).fetchone()
            assert rows[0] == 2


@pytest.mark.integration
@pytest.mark.postgres
def test_trade_trade_id_is_unique_within_a_day_and_not_across_days(scratch_db: Any) -> None:
    """The plan's own consequence, checked rather than assumed (D-P4-05): a writer that
    derives `dt` from `now()` instead of the event time writes a second row per retry."""
    with restored(scratch_db):
        _create_child(scratch_db, "trade", date(2027, 7, 1))
        _create_child(scratch_db, "trade", date(2027, 7, 2))
        with scratch_db.connection() as conn:
            _exec(conn, INSERT_TRADE, (date(2027, 7, 1), 0, 450000, 1, "qa_dup"))
            with pytest.raises(psycopg.errors.UniqueViolation) as rejected:
                _exec(conn, INSERT_TRADE, (date(2027, 7, 1), 0, 450000, 2, "qa_dup"))
            assert rejected.value.sqlstate == "23505"
            _exec(conn, INSERT_TRADE, (date(2027, 7, 2), 0, 450000, 3, "qa_dup"))
            rows = conn.execute(
                "SELECT dt FROM trade WHERE venue_trade_id = 'qa_dup' ORDER BY dt"
            ).fetchall()
            assert tuple(row[0] for row in rows) == (date(2027, 7, 1), date(2027, 7, 2))


@pytest.mark.integration
@pytest.mark.postgres
def test_the_book_snapshot_key_binds_despite_the_default_conn_epoch(scratch_db: Any) -> None:
    """`conn_epoch` is `NOT NULL DEFAULT 0`, so omitting it twice is a duplicate, not two
    NULLs that a `UNIQUE` would let through (schema module docstring, deviation 2)."""
    with restored(scratch_db):
        _create_child(scratch_db, "book_snapshot_index", date(2027, 8, 1))
        _create_child(scratch_db, "book_snapshot_index", date(2027, 8, 2))
        with scratch_db.connection() as conn:
            _exec(conn, INSERT_SNAPSHOT, (date(2027, 8, 1), "qa_seq", 1))
            with pytest.raises(psycopg.errors.UniqueViolation) as rejected:
                _exec(conn, INSERT_SNAPSHOT, (date(2027, 8, 1), "qa_seq", 2))
            assert rejected.value.sqlstate == "23505"
            _exec(conn, INSERT_SNAPSHOT, (date(2027, 8, 2), "qa_seq", 3))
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
    """Two `CHECK`s the anchor's data model implies: a binary market pays exactly two
    sides, and `book_head.status` is a `BookStatus` member."""
    with restored(scratch_db):
        _create_child(scratch_db, "resolution", date(2027, 8, 1))
        with scratch_db.connection() as conn:
            with pytest.raises(psycopg.errors.CheckViolation) as empty:
                _exec(conn, INSERT_RESOLUTION, (date(2027, 8, 1), 1, "{}"))
            assert empty.value.sqlstate == "23514"
            with pytest.raises(psycopg.errors.CheckViolation) as three:
                _exec(conn, INSERT_RESOLUTION, (date(2027, 8, 1), 2, "{1000000,0,0}"))
            assert three.value.sqlstate == "23514"
            _exec(conn, INSERT_RESOLUTION, (date(2027, 8, 1), 3, "{1000000,0}"))
            with pytest.raises(psycopg.errors.CheckViolation) as status:
                _exec(conn, INSERT_BOOK_HEAD, ("BOGUS",))
            assert status.value.sqlstate == "23514"
            _exec(conn, INSERT_BOOK_HEAD, ("LIVE",))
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
    """`valid` is half-open `[)` and nothing else: an unbounded literal like `'[]'` is not
    even a range (22P02, so the `CHECK` never sees it), and an inclusive upper bound is
    refused with 23514 rather than silently overlapping the next version."""
    with scratch_db.connection() as conn:
        _exec(conn, INSERT_MARKET)
        try:
            for malformed in ("[]", "(]"):
                with pytest.raises(psycopg.errors.InvalidTextRepresentation) as bad:
                    _exec(conn, INSERT_VERSION, (malformed, f"qa_{malformed}"))
                assert bad.value.sqlstate == "22P02"
            with pytest.raises(psycopg.errors.CheckViolation) as inclusive:
                _exec(conn, INSERT_VERSION, ("[2027-01-01,2027-02-01]", "qa_inclusive"))
            assert inclusive.value.sqlstate == "23514"
            _exec(conn, INSERT_VERSION, ("[2027-01-01,)", "qa_open"))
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
    """Recorded, not endorsed: D-02 says integers only, and the database does not enforce it.

    A `float` bound for a `bigint` column is cast by PostgreSQL's assignment cast, which
    rounds (`float8` rounds half to even, `numeric` half away from zero). A writer that
    hands over a float gets a plausible value and no error, so "micros everywhere" is a
    convention the schema does not check.
    """
    with restored(scratch_db):
        _create_child(scratch_db, "trade", date(2027, 9, 1))
        with scratch_db.connection() as conn:
            _exec(conn, INSERT_TRADE, (date(2027, 9, 1), 1.5, 450000.7, 1, "qa_float"))
            row = conn.execute(
                "SELECT outcome_index, price_micros FROM trade WHERE venue_trade_id = 'qa_float'"
            ).fetchone()
            assert row == (2, 450001)


@pytest.mark.integration
@pytest.mark.postgres
def test_no_float_numeric_or_json_column_in_the_live_catalog(scratch_db: Any) -> None:
    """D-02 and D-03, read from the catalog rather than from the metadata: no `numeric`,
    no float, no `json`/`jsonb` anywhere in the twelve tables."""
    forbidden = ("numeric", "real", "double precision", "json", "jsonb", "money")
    with scratch_db.connection() as conn:
        rows = conn.execute(
            "SELECT table_name, column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = 'public' AND table_name = ANY(%s) AND data_type = ANY(%s) "
            "ORDER BY table_name, column_name",
            (sorted(metadata.tables), list(forbidden)),
        ).fetchall()
    assert [tuple(row) for row in rows] == []


# --- 7. the drift check, and the source gate that backs it -----------------------------


def _live_check_values(conn: psycopg.Connection[Any], table: str, column: str) -> set[str]:
    """The quoted values of the live `<table>_<column>_check`, or a failure if it is absent."""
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
    """A drift test that cannot fail is worthless, so this proves the comparison discriminates.

    The live set equals the enum, differs from the enum plus one value (a revision that
    froze a value the enum dropped), and differs from the enum minus one value (a revision
    that missed a member). No database is mutated.
    """
    with scratch_db.connection() as conn:
        live = _live_check_values(conn, "book_head", "status")
    expected = {member.value for member in BookStatus}
    assert live == expected
    assert live != expected | {"BOGUS"}
    assert live != expected - {"LIVE"}
    assert live - {"LIVE"} != expected


def _gate_offenders(source: str) -> tuple[int, list[str]]:
    """The plan's Task 6 source gate, re-implemented verbatim over one source string.

    Returns `(literal drop calls seen, offenders)`. A call whose first argument is not a
    string constant is skipped entirely rather than counted, which is what makes the
    non-literal shape below a bypass.
    """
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
    """Reported, not fixed: the gate stops the shapes the plan names and only those.

    The plan documents one limit (`op.execute("DROP TABLE ...")`). The second — a first
    argument that is not a string constant — is undocumented and equally silent.
    """
    # Caught: the literal form the gate exists for.
    assert _gate_offenders('op.drop_table("trade_2026_03_02")') == (1, ["trade_2026_03_02"])
    assert _gate_offenders('op.drop_table("market_version")') == (1, [])
    # Documented limit: `op.execute` is not a `drop_table` call at all.
    assert _gate_offenders('op.execute("DROP TABLE trade_2026_03_02")') == (0, [])
    # Undocumented limit: a non-constant first argument is skipped, not counted.
    assert _gate_offenders('op.drop_table(sa.table("trade_2026_03_02"))') == (0, [])
    assert _gate_offenders("op.drop_table(names.pop())") == (0, [])

    # The real gate is not vacuous: the shipped revisions do make literal drop calls.
    calls = 0
    for path in sorted(VERSIONS.glob("*.py")):
        seen, offenders = _gate_offenders(path.read_text(encoding="utf-8"))
        calls += seen
        assert offenders == [], f"{path.name}: {offenders}"
    assert calls > 0, "no revision makes a literal drop call, so the gate proves nothing"
