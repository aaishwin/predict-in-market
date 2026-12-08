"""The Phase 4 acceptance suite (plan Task 6; anchor Phase 4, lines 572-589).

Four checks the anchor names, each with one test that can fail:

* `upgrade head` twice is a no-op — `test_a_second_upgrade_head_changes_nothing`.
* `EXPLAIN` on a window query touches exactly one partition —
  `test_a_window_query_prunes_to_exactly_one_partition`.
* the exclusion constraint rejects overlapping versions —
  `test_an_overlapping_version_is_rejected_while_a_touching_range_is_accepted`.
* autogenerate is empty against a database holding a partition child —
  `test_alembic_check_is_empty_with_a_fresh_partition_child`.

Everything here except `test_no_revision_drops_a_table_outside_the_metadata` touches a
live database, so it carries both `integration` (the plan's marker) and `postgres` (the
guard's, which needs port 5432 and not Redis). That source gate is an `ast` scan and needs
nothing, so it carries neither marker and runs in the metadata-only pass.

Assertions are exact tuples or sets, never `assert result`: a truthiness check on a
`CompletedProcess` passes for any non-empty output, and the whole point of this file is that
a green run means the DDL behaves.
"""

from __future__ import annotations

import ast
import re
import time
import typing
from datetime import date
from enum import StrEnum
from pathlib import Path
from typing import Any, Final, cast

import psycopg
import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext

from pme.contracts.book import AgeBasis
from pme.contracts.enums import (
    BookSource,
    BookStatus,
    Comparator,
    GroupRole,
    MarketStatus,
    QtyBasis,
    ReasonCode,
)
from pme.contracts.market import TimeBasis
from pme.contracts.records import TakerSide
from pme.store.partitions import (
    PARTITIONED,
    MaintenanceResult,
    child_name,
    create_partition_sql,
    detach_sql,
    drop_sql,
    partition_maintenance,
)
from pme.store.schema import metadata

REPO_ROOT = Path(__file__).resolve().parents[2]
VERSIONS = REPO_ROOT / "alembic" / "versions"

# The day every deterministic case uses. Fixed dates, never `date.today()`: an assertion
# about the partition rule must not change with the calendar.
NOW = date(2026, 3, 2)

INSERT_VERSION: Final[str] = (
    "INSERT INTO market_version (market_id, valid, claim_hash, market_type, group_role, "
    "comparator, time_basis, tick_micros) "
    "VALUES (%s, %s::tstzrange, %s, 'binary', 'MEMBER', 'EQ', 'instant', 10000)"
)

# One row per enum-backed column: `(table, column, expected values)`. A new enum column is
# one line here, and `test_every_enum_constraint_is_listed` fails until it is added.
ENUM_COLUMNS: tuple[tuple[str, str, Any], ...] = (
    ("market", "group_role", GroupRole),
    ("market", "status", MarketStatus),
    ("market_version", "group_role", GroupRole),
    ("market_version", "comparator", Comparator),
    ("market_version", "time_basis", TimeBasis),
    ("book_head", "status", BookStatus),
    ("book_head", "source", BookSource),
    ("book_head", "reason", ReasonCode),
    ("book_head", "age_basis", AgeBasis),
    ("book_snapshot_index", "status", BookStatus),
    ("book_snapshot_index", "source", BookSource),
    ("trade", "qty_basis", QtyBasis),
    ("trade", "taker_side", TakerSide),
)


# --- helpers ---------------------------------------------------------------------------


def _revisions(conn: psycopg.Connection[Any]) -> tuple[str, ...]:
    rows = conn.execute("SELECT version_num FROM alembic_version").fetchall()
    return tuple(sorted(str(row[0]) for row in rows))


def _tables(conn: psycopg.Connection[Any]) -> tuple[str, ...]:
    # `r` is an ordinary table and `p` a partitioned parent; the four bulk tables are `p`.
    rows = conn.execute(
        "SELECT relname FROM pg_class "
        "WHERE relkind IN ('r', 'p') AND relnamespace = 'public'::regnamespace"
    ).fetchall()
    return tuple(sorted(str(row[0]) for row in rows))


def _extensions(conn: psycopg.Connection[Any]) -> tuple[str, ...]:
    # `plpgsql` is PostgreSQL's own default extension in every database, not this schema's.
    rows = conn.execute("SELECT extname FROM pg_extension WHERE extname <> 'plpgsql'").fetchall()
    return tuple(sorted(str(row[0]) for row in rows))


def _children(conn: psycopg.Connection[Any], table: str) -> tuple[str, ...]:
    rows = conn.execute(
        """
        SELECT child.relname
          FROM pg_inherits AS i
          JOIN pg_class AS child ON child.oid = i.inhrelid
          JOIN pg_class AS parent ON parent.oid = i.inhparent
         WHERE parent.oid = to_regclass(%s)
         ORDER BY child.relname
        """,
        (table,),
    ).fetchall()
    return tuple(str(row[0]) for row in rows)


def _run(conn: psycopg.Connection[Any], statement: str) -> None:
    """Execute one statement a registry emitter built (`create_partition_sql`, `detach_sql`,
    `drop_sql`).

    `psycopg` types `execute` to take a `LiteralString` or a `Composable` so it can prove the
    text carries no caller input. These strings come from emitters that compose a frozen
    registry name with `Identifier` and `Literal`, which is the same guarantee by
    construction, so the cast states it once instead of wrapping each emitter.
    """
    # pi-lens-ignore: python-sql-injection
    conn.execute(cast(Any, statement))


def _insert_version(
    conn: psycopg.Connection[Any], market_id: str, valid: str, claim_hash: str
) -> None:
    """One `market_version` row; the statement is the module constant, values are bound."""
    # pi-lens-ignore: python-sql-injection
    conn.execute(INSERT_VERSION, (market_id, valid, claim_hash))


def _create_children(conn: psycopg.Connection[Any], table: str, starts: tuple[date, ...]) -> None:
    for start in starts:
        _run(conn, create_partition_sql(table, start))


def _drop_children(conn: psycopg.Connection[Any], starts: tuple[date, ...]) -> None:
    """Detach then drop, the same two statements `partition_maintenance` uses."""
    for start in starts:
        child = child_name("trade", start)
        existing = conn.execute("SELECT to_regclass(%s)", (child,)).fetchone()
        if existing is not None and existing[0] is not None:
            _run(conn, detach_sql(child))
            _run(conn, drop_sql(child))


def _relation_names(node: Any) -> set[str]:
    """Every `Relation Name` anywhere in the plan JSON, at any depth.

    A set of relation names, not `len(Plan.Plans)` and not `Plan["Relation Name"]`:
    PostgreSQL removes the `Append` node when pruning leaves one child, so the scanned
    child is then the top-level node and a child-count assertion reads 0 and proves
    nothing about which child was read.
    """
    if isinstance(node, dict):
        found = {
            value
            for key, value in node.items()
            if key == "Relation Name" and isinstance(value, str)
        }
        return found | set().union(*(_relation_names(value) for value in node.values()))
    if isinstance(node, list):
        return set().union(*(_relation_names(value) for value in node))
    return set()


def _values(spec: Any) -> set[str]:
    """A `StrEnum`'s values, or a `Literal`'s arguments: the two shapes an enum column has."""
    if isinstance(spec, type) and issubclass(spec, StrEnum):
        return {member.value for member in spec}
    return {str(argument) for argument in typing.get_args(spec)}


def _live_check_literals(conn: psycopg.Connection[Any], table: str, column: str) -> set[str]:
    """The quoted values of the live `<table>_<column>_check`, or a failure if it is absent."""
    name = f"{table}_{column}_check"
    row = conn.execute(
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
        "WHERE conname = %s AND conrelid = %s::regclass AND contype = 'c'",
        (name, table),
    ).fetchone()
    assert row is not None, f"{table} has no live CHECK named {name}"
    return set(re.findall(r"'([^']*)'", str(row[0])))


def _dotted(node: ast.expr) -> str:
    """`op.drop_table` from the call's `func` node, or a partial name for anything else."""
    parts: list[str] = []
    current: ast.expr = node
    while isinstance(current, ast.Attribute):
        parts.append(current.attr)
        current = current.value
    if isinstance(current, ast.Name):
        parts.append(current.id)
    return ".".join(reversed(parts))


# --- 1. `upgrade head` twice is a no-op -------------------------------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_a_second_upgrade_head_changes_nothing(scratch_db: Any) -> None:
    """A second `upgrade head` exits 0 and moves neither `alembic_version` nor the catalog."""
    with scratch_db.connection() as conn:
        before = (_revisions(conn), _tables(conn))
    # Exact, so an empty read cannot pass: 12 metadata tables plus Alembic's own bookkeeping.
    assert before[0] != ()
    assert before[1] == tuple(sorted({*metadata.tables, "alembic_version"}))

    second = scratch_db.alembic("upgrade", "head")
    assert second.returncode == 0, second.stdout + second.stderr

    with scratch_db.connection() as conn:
        after = (_revisions(conn), _tables(conn))
    # Asserted on the catalog rather than on the absence of `Running upgrade` in the output:
    # that line is Alembic's log wording, which a logging level or a `--quiet` flag removes,
    # while `alembic_version` and `pg_class` are the state a second run must not move.
    assert after == before


# --- 2. downgrade base then upgrade, with `btree_gist` kept (D-P4-10) -------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_downgrade_to_base_then_upgrade_head_keeps_btree_gist(scratch_db: Any) -> None:
    """`upgrade -> downgrade base -> upgrade` all exit 0 and the exclusion constraint's
    extension survives the downgrade."""
    down = scratch_db.alembic("downgrade", "base")
    assert down.returncode == 0, down.stdout + down.stderr
    with scratch_db.connection() as conn:
        # Every revision table is gone, and `btree_gist` is not (D-P4-10): `IF NOT EXISTS`
        # makes the re-upgrade free, and dropping a database-wide extension is an operator
        # action rather than a schema rollback.
        assert _revisions(conn) == ()
        assert _tables(conn) == ("alembic_version",)
        assert _extensions(conn) == ("btree_gist",)

    up = scratch_db.alembic("upgrade", "head")
    assert up.returncode == 0, up.stdout + up.stderr
    with scratch_db.connection() as conn:
        assert _extensions(conn) == ("btree_gist",)
        assert _tables(conn) == tuple(sorted({*metadata.tables, "alembic_version"}))


# --- 3. the exclusion constraint (SQLSTATE 23P01) ---------------------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_an_overlapping_version_is_rejected_while_a_touching_range_is_accepted(
    scratch_db: Any,
) -> None:
    """Overlapping `valid` ranges for one market fail with 23P01; ranges that only touch pass."""
    market_id = "mkt_overlap_probe"
    with scratch_db.connection() as conn:
        conn.execute(
            "INSERT INTO market (market_id, venue, venue_market_id, market_type, group_role, "
            "status) VALUES (%s, 'kalshi', 'KXPROBE', 'binary', 'MEMBER', 'ACTIVE')",
            (market_id,),
        )
        try:
            _insert_version(conn, market_id, "[2026-01-01,2026-02-01)", "hash_a")
            with pytest.raises(psycopg.errors.ExclusionViolation) as rejected:
                _insert_version(conn, market_id, "[2026-01-15,2026-03-01)", "hash_b")
            assert rejected.value.sqlstate == "23P01"
            # Half-open `[)` throughout: `market_version_valid_half_open_check` enforces it,
            # and an inclusive upper bound would make these two rows overlap.
            _insert_version(conn, market_id, "[2026-02-01,2026-03-01)", "hash_c")
            rows = conn.execute(
                "SELECT claim_hash FROM market_version WHERE market_id = %s ORDER BY lower(valid)",
                (market_id,),
            ).fetchall()
            assert tuple(str(row[0]) for row in rows) == ("hash_a", "hash_c")
        finally:
            conn.execute("DELETE FROM market_version WHERE market_id = %s", (market_id,))
            conn.execute("DELETE FROM market WHERE market_id = %s", (market_id,))


@pytest.mark.integration
@pytest.mark.postgres
def test_a_version_range_with_an_inclusive_upper_bound_is_rejected(scratch_db: Any) -> None:
    """`[)` is enforced, not assumed: an inclusive upper bound fails the CHECK with 23514."""
    market_id = "mkt_half_open_probe"
    with scratch_db.connection() as conn:
        conn.execute(
            "INSERT INTO market (market_id, venue, venue_market_id, market_type, group_role, "
            "status) VALUES (%s, 'kalshi', 'KXHALF', 'binary', 'MEMBER', 'ACTIVE')",
            (market_id,),
        )
        try:
            with pytest.raises(psycopg.errors.CheckViolation) as rejected:
                _insert_version(conn, market_id, "[2026-01-01,2026-02-01]", "hash_x")
            assert rejected.value.sqlstate == "23514"
        finally:
            conn.execute("DELETE FROM market_version WHERE market_id = %s", (market_id,))
            conn.execute("DELETE FROM market WHERE market_id = %s", (market_id,))


# --- 4. window pruning from `EXPLAIN (FORMAT JSON)` -------------------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_a_window_query_prunes_to_exactly_one_partition(scratch_db: Any) -> None:
    """`WHERE dt = DATE '2026-03-02'` reads `trade_2026_03_02` and no other child at all."""
    starts = (date(2026, 3, 1), date(2026, 3, 2))
    with scratch_db.connection() as conn:
        _create_children(conn, "trade", starts)
        try:
            assert _children(conn, "trade") == ("trade_2026_03_01", "trade_2026_03_02")
            plan = conn.execute(
                "EXPLAIN (FORMAT JSON) SELECT venue, market_id FROM trade "
                "WHERE dt = DATE '2026-03-02'"
            ).fetchone()[0]
        finally:
            _drop_children(conn, starts)
    assert _relation_names(plan) == {"trade_2026_03_02"}


# --- 5. autogenerate is empty with a maintained child present (the fence) ---------------


@pytest.mark.integration
@pytest.mark.postgres
def test_alembic_check_is_empty_with_a_fresh_partition_child(scratch_db: Any) -> None:
    """`alembic check` exits 0 while a daily `trade` child and a monthly `raw_segment` child
    exist, so the fence — not a childless database — is what keeps autogenerate empty."""
    with scratch_db.connection() as conn:
        _create_children(conn, "trade", (date(2026, 3, 2),))
        _create_children(conn, "raw_segment", (date(2026, 3, 1),))
        try:
            assert _children(conn, "trade") == ("trade_2026_03_02",)
            assert _children(conn, "raw_segment") == ("raw_segment_2026_03",)
            check = scratch_db.alembic("check")
            assert check.returncode == 0, check.stdout + check.stderr
        finally:
            _drop_children(conn, (date(2026, 3, 2),))
            child = child_name("raw_segment", date(2026, 3, 1))
            _run(conn, detach_sql(child))
            _run(conn, drop_sql(child))


# --- 6. `partition_maintenance` is idempotent ------------------------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_partition_maintenance_is_idempotent(scratch_db: Any) -> None:
    """The first run creates exactly the fresh window; the second creates and drops nothing."""
    with scratch_db.connection() as conn:
        first = partition_maintenance(conn, now=NOW)
        after_first = {table: _children(conn, table) for table in PARTITIONED}
        second = partition_maintenance(conn, now=NOW)
        after_second = {table: _children(conn, table) for table in PARTITIONED}

    assert first.skipped is False
    # Registry order, then start date: monthly tables take one child per month, daily ones
    # one per day. `+(NOW + 1 interval)` is created so a run at the boundary has a home.
    assert first.created == (
        "raw_segment_2026_03",
        "raw_segment_2026_04",
        "book_snapshot_index_2026_03_02",
        "book_snapshot_index_2026_03_03",
        "trade_2026_03_02",
        "trade_2026_03_03",
        "resolution_2026_03",
        "resolution_2026_04",
    )
    assert first.dropped == ()
    assert first.analyzed == tuple(PARTITIONED)
    assert second == MaintenanceResult(created=(), dropped=(), analyzed=(), skipped=False)
    # No new relation either: the same children, in the same order, after the second run.
    assert after_second == after_first


# --- 7. a childless parent rejects an `INSERT` -----------------------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_a_childless_partitioned_parent_rejects_an_insert(scratch_db: Any) -> None:
    """A partitioned parent with no partition refuses the row with 23514, which is why
    maintenance is part of the deploy rather than a follow-up."""
    with scratch_db.connection() as conn:
        # A throwaway parent of the same shape, not the migrated one: this must hold whatever
        # children another test left behind, so it cannot depend on the fixture's state.
        conn.execute("CREATE TABLE childless_probe (dt date NOT NULL) PARTITION BY RANGE (dt)")
        try:
            with pytest.raises(psycopg.errors.CheckViolation) as rejected:
                conn.execute("INSERT INTO childless_probe (dt) VALUES (DATE '2026-03-02')")
            assert rejected.value.sqlstate == "23514"
            assert "no partition of relation" in str(rejected.value)
            count = conn.execute("SELECT count(*) FROM childless_probe").fetchone()[0]
            assert count == 0
        finally:
            conn.execute("DROP TABLE childless_probe")


# --- 8. `lock_timeout` aborts instead of waiting (D-P4-04) -----------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_lock_timeout_aborts_maintenance_instead_of_queueing(scratch_db: Any) -> None:
    """A blocked partition DDL fails with 55P03 in about the 3 s `lock_timeout` names.

    Slow on purpose: it waits out the 3 s timeout, and waiting on a lock is the point —
    the alternative being proved against is a maintenance run that queues every later
    `INSERT` on the parent behind an `ACCESS EXCLUSIVE` request.
    """
    with scratch_db.connection(autocommit=False) as blocker, scratch_db.connection() as conn:
        try:
            blocker.execute("LOCK TABLE raw_segment IN ACCESS EXCLUSIVE MODE")
            started = time.monotonic()
            with pytest.raises(psycopg.errors.LockNotAvailable) as aborted:
                # `raw_segment` is first in the registry and its window never reaches 2031,
                # so the first statement of the run is a create that needs the blocked lock.
                partition_maintenance(conn, now=date(2031, 1, 1))
            elapsed = time.monotonic() - started
        finally:
            blocker.rollback()
    assert aborted.value.sqlstate == "55P03"
    assert 2.5 <= elapsed < 15.0, f"lock_timeout did not fire near 3 s: {elapsed:.1f}s"


# --- 9. enum drift, checked live ------------------------------------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_every_enum_check_on_the_live_schema_matches_its_python_enum(scratch_db: Any) -> None:
    """Each live enum `CHECK` lists exactly the Python enum's values — the drift check that
    fails, because a value missing from a revision is invisible in the metadata."""
    with scratch_db.connection() as conn:
        for table, column, spec in ENUM_COLUMNS:
            actual = _live_check_literals(conn, table, column)
            assert actual == _values(spec), (
                f"{table}.{column}: live {sorted(actual)} != enum {sorted(_values(spec))}"
            )


def test_every_enum_constraint_is_listed_in_enum_columns() -> None:
    """Every `col IN (...)` CHECK in the metadata is driven by `ENUM_COLUMNS`, so a new enum
    column cannot go unchecked. Metadata only: no database, no marker."""
    declared = {
        (table.name, str(constraint.name)[len(table.name) + 1 : -len("_check")])
        for table in metadata.tables.values()
        for constraint in table.constraints
        if isinstance(constraint, sa.CheckConstraint)
        and constraint.name is not None
        and str(constraint.name).startswith(f"{table.name}_")
        and str(constraint.name).endswith("_check")
        and " IN (" in str(constraint.sqltext)
    }
    assert declared == {(table, column) for table, column, _ in ENUM_COLUMNS}


# --- 10. the CI source gate -----------------------------------------------------------


def test_no_revision_drops_a_table_outside_the_metadata() -> None:
    """Every `op.drop_table` / `op.drop_column` literal argument in a revision names a table
    in `pme.store.schema.metadata`, so no revision can drop a partition child.

    The limit, stated so nobody treats this as a guarantee: the scan reads call arguments,
    so a revision that drops a table through `op.execute("DROP TABLE ...")` passes this
    gate. Review remains the control.
    """
    destinations = set(metadata.tables)
    offenders: list[str] = []
    calls = 0
    revisions = sorted(VERSIONS.glob("*.py"))
    for path in revisions:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or _dotted(node.func) not in {
                "op.drop_table",
                "op.drop_column",
            }:
                continue
            if not node.args:
                continue
            first = node.args[0]
            if not (isinstance(first, ast.Constant) and isinstance(first.value, str)):
                continue
            calls += 1
            if first.value not in destinations:
                offenders.append(f"{path.name}: {_dotted(node.func)}({first.value!r})")
    assert offenders == []
    assert revisions, "no revision files were found, so this gate proves nothing"
    # A refactor to keyword arguments (`op.drop_table(table_name=...)`) would silently empty
    # the scan, so the count is asserted rather than assumed.
    assert calls > 0, "the scan found no drop calls, so this gate proves nothing"


# --- the plan's failure scenario: a UNIQUE without the partition key -------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_a_unique_omitting_the_partition_key_is_uncreatable(scratch_db: Any) -> None:
    """PostgreSQL refuses a partitioned table whose `UNIQUE` omits `dt`, which is why every
    key on a bulk table carries it and idempotency is per day."""
    with scratch_db.connection() as conn:
        with pytest.raises(psycopg.errors.FeatureNotSupported) as rejected:
            conn.execute(
                "CREATE TABLE unique_without_dt_probe (venue text NOT NULL, dt date NOT NULL, "
                "UNIQUE (venue)) PARTITION BY RANGE (dt)"
            )
        # 0A000 on PostgreSQL 14 and 17 alike: `transformPartitionedConstraint` reports the
        # missing partition-key column as unsupported rather than malformed.
        assert rejected.value.sqlstate == "0A000"
        assert conn.execute("SELECT to_regclass('unique_without_dt_probe')").fetchone()[0] is None


@pytest.mark.integration
@pytest.mark.postgres
def test_every_unique_on_a_partitioned_parent_lists_dt(scratch_db: Any) -> None:
    """The live catalog: each `UNIQUE` on the four parents lists `dt`, since a key without it
    cannot be created and a reference to one would fail at deploy time."""
    with scratch_db.connection() as conn:
        rows = conn.execute(
            "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE contype = 'u' AND conrelid::regclass::text = ANY(%s)",
            (sorted(PARTITIONED),),
        ).fetchall()
    assert len(rows) == 4, f"expected one unique per parent, found {sorted(r[0] for r in rows)}"
    missing = {
        str(name): str(definition)
        for name, definition in rows
        if "dt" not in _unique_columns(str(definition))
    }
    assert missing == {}


def _unique_columns(definition: str) -> tuple[str, ...]:
    """The column list of `UNIQUE (a, b, dt)`, from `pg_get_constraintdef` output."""
    inner = definition.partition("(")[2].rpartition(")")[0]
    return tuple(part.strip() for part in inner.split(","))


# --- revision 0003, read statically (audit: the riskiest change, no Postgres here) -------
# 0003 cannot run on this host, so these are text-level claims about the revision read
# beside `pme.store.schema` and 0001/0002. They are not a proof that the DDL executes.
# The one claim they *do* prove at runtime is Alembic's own comparison semantics, which is
# what decides whether `alembic check` stays empty.


def _module_constants(path: Path) -> dict[str, str]:
    """Every module-level string constant, read by `ast` so no revision is imported."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    values: dict[str, str] = {}
    for node in tree.body:
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        target = node.targets[0]
        if not isinstance(target, ast.Name):
            continue
        try:
            literal = ast.literal_eval(node.value)
        except ValueError:
            continue
        if isinstance(literal, str):
            values[target.id] = literal
    return values


def _revision_header(path: Path) -> dict[str, object]:
    """`revision`, `down_revision` and the rest of the annotated header, by `ast`."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    header: dict[str, object] = {}
    for node in tree.body:
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            if node.value is None:
                continue
            try:
                header[node.target.id] = ast.literal_eval(node.value)
            except ValueError:
                header[node.target.id] = None
    return header


def _executed_constants(path: Path, function: str) -> tuple[str, ...]:
    """The text of every `op.execute(CONSTANT)` in one of the revision's functions.

    A `Name` argument is resolved against the module's string constants, so the statements
    compared below are the ones `upgrade()`/`downgrade()` actually pass.
    """
    constants = _module_constants(path)
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef) or node.name != function:
            continue
        statements: list[str] = []
        for call in ast.walk(node):
            if not isinstance(call, ast.Call):
                continue
            if not (isinstance(call.func, ast.Attribute) and call.func.attr == "execute"):
                continue
            if not call.args:
                continue
            argument = call.args[0]
            if isinstance(argument, ast.Name):
                statements.append(constants[argument.id])
            else:
                statements.append(str(ast.literal_eval(argument)))
        return tuple(statements)
    raise AssertionError(f"{path.name} has no {function}()")


def test_the_revision_chain_is_linear_and_ends_at_0003() -> None:
    """0001 -> 0002 -> 0003, one head, no branch and no skipped parent."""
    headers: dict[str, dict[str, Any]] = {
        path.name: _revision_header(path) for path in sorted(VERSIONS.glob("*.py"))
    }
    by_revision: dict[str, tuple[str, dict[str, Any]]] = {
        str(header["revision"]): (name, header) for name, header in headers.items()
    }

    assert set(by_revision) == {"0001", "0002", "0003"}
    assert by_revision["0001"][1]["down_revision"] is None
    assert by_revision["0002"][1]["down_revision"] == "0001"
    # The claim under audit: 0003 hangs off 0002's head, not off 0001.
    assert by_revision["0003"][1]["down_revision"] == "0002"

    referenced = {header["down_revision"] for header in headers.values()}
    heads = set(by_revision) - referenced
    assert heads == {"0003"}, f"expected exactly one head (0003), found {sorted(heads)}"


def test_0003_adds_the_check_under_the_name_the_metadata_builds() -> None:
    """The constraint name is the only thing that keeps `alembic check` from re-adding it.

    Read off both sides: the name `schema.py` passes to `_add_check`, and the name in
    0003's `ADD CONSTRAINT` text.
    """
    revision = VERSIONS / "0003_age_basis_and_sha256_checks.py"
    upgrade = _executed_constants(revision, "upgrade")
    add = next(statement for statement in upgrade if "ADD CONSTRAINT" in statement)

    match = re.search(r"ADD CONSTRAINT (\S+) CHECK \((.*)\)$", add)
    assert match is not None, f"cannot read the ADD CONSTRAINT statement: {add!r}"
    name, condition = match.group(1), match.group(2)

    declared = {
        str(constraint.name): str(constraint.sqltext)
        for constraint in metadata.tables["book_snapshot_index"].constraints
        if isinstance(constraint, sa.CheckConstraint)
    }
    assert name in declared, f"0003 creates {name}, which the metadata does not declare"
    assert condition == declared[name], (
        f"0003 checks {condition!r} but the metadata checks {declared[name]!r}"
    )


def test_0003_sets_the_default_the_metadata_declares() -> None:
    """`ALTER COLUMN ... SET DEFAULT 'VENUE'` and `server_default=sa.text("'VENUE'")` agree.

    The literal is read off the metadata's own `server_default.arg` rather than restated, so
    the two sides cannot agree by copy.
    """
    column = metadata.tables["book_head"].c.age_basis
    assert isinstance(column.server_default, sa.DefaultClause), column.server_default
    declared_default = str(column.server_default.arg)
    assert declared_default == "'VENUE'", declared_default

    revision = VERSIONS / "0003_age_basis_and_sha256_checks.py"
    upgrade = _executed_constants(revision, "upgrade")
    set_default = next(
        statement
        for statement in upgrade
        if "SET DEFAULT" in statement and "age_basis" in statement
    )

    assert set_default.endswith(f"SET DEFAULT {declared_default}")
    assert set_default.startswith("ALTER TABLE book_head ALTER COLUMN age_basis")


def test_alembic_does_not_compare_check_constraint_text_at_all() -> None:
    """The library semantics the audit question rests on, executed rather than assumed.

    `PostgresqlImpl.compare_check_constraint` returns `Equal` unconditionally, so 0003's
    constraint *text* cannot make `alembic check` drift; only the name can, because add and
    remove are matched by name. Text parity is a readability property, and the test above
    pins it for that reason rather than for drift.
    """
    context = MigrationContext.configure(dialect_name="postgresql")
    impl = context.impl
    assert impl is not None

    metadata_side = sa.CheckConstraint("sha256 ~ '^[0-9a-f]{64}$'", name="probe_check")
    differently_worded = sa.CheckConstraint("1 = 1", name="probe_check")

    assert impl.compare_check_constraint(metadata_side, differently_worded).is_equal


def test_0003_downgrade_is_the_exact_inverse_of_upgrade() -> None:
    """Drop the check, restore the predecessor's default, and touch nothing else.

    0001 declared `server_default=sa.text("'RECEIVE'")`, so that is the literal a rollback
    must restore; anything else leaves a database that is neither 0002 nor 0003.
    """
    fallback = VERSIONS / "0001_initial.py"
    source = fallback.read_text(encoding="utf-8")
    assert '"age_basis"' in source and "'RECEIVE'" in source, (
        "0001 no longer declares the RECEIVE default, so this inverse check is stale"
    )

    revision = VERSIONS / "0003_age_basis_and_sha256_checks.py"
    upgrade = _executed_constants(revision, "upgrade")
    downgrade = _executed_constants(revision, "downgrade")

    added = next(statement for statement in upgrade if "ADD CONSTRAINT" in statement)
    dropped = next(statement for statement in downgrade if "DROP CONSTRAINT" in statement)
    name = re.search(r"ADD CONSTRAINT (\S+) CHECK", added)
    assert name is not None
    assert dropped.endswith(f"DROP CONSTRAINT {name.group(1)}")
    assert dropped.startswith("ALTER TABLE book_snapshot_index")

    restored = next(statement for statement in downgrade if "SET DEFAULT" in statement)
    assert restored.endswith("SET DEFAULT 'RECEIVE'")
    assert restored.startswith("ALTER TABLE book_head ALTER COLUMN age_basis")

    # Nothing else moved: the revision is one column default and one constraint, both ways.
    def subjects(statements: tuple[str, ...]) -> set[str]:
        return {
            re.sub(r"^ALTER TABLE (\S+) .*", r"\1", statement)
            for statement in statements
            if statement.startswith("ALTER TABLE")
        }

    assert subjects(upgrade) == subjects(downgrade) == {"book_head", "book_snapshot_index"}


def test_0003_uses_only_statement_forms_postgresql_accepts() -> None:
    """A text lock, not a proof: PG 17 accepts both forms, and neither needs a rewrite.

    `ADD CONSTRAINT … CHECK` on a partitioned parent is supported (it recurses to existing
    children) and `ALTER COLUMN … SET DEFAULT` is a catalog-only change. What PostgreSQL 17
    rejects are `DETACH PARTITION CONCURRENTLY` inside a transaction and `NOT VALID` on a
    partitioned parent's new constraint with existing children, so neither appears here.
    """
    revision = VERSIONS / "0003_age_basis_and_sha256_checks.py"
    statements = _executed_constants(revision, "upgrade") + _executed_constants(
        revision, "downgrade"
    )

    for statement in statements:
        assert "CONCURRENTLY" not in statement, statement
        assert "NOT VALID" not in statement, statement
        assert statement.split()[0] in {"SET", "ALTER"}, statement
