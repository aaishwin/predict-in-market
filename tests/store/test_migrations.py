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
    GroupSemantics,
    MarketStatus,
    PipelineMode,
    QtyBasis,
    ReasonCode,
)
from pme.contracts.market import TimeBasis
from pme.contracts.normalize import DeadLetterReason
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

NOW = date(2026, 3, 2)

CLAUSE_HASH: Final[str] = "v1:" + "a" * 64

INSERT_VERSION: Final[str] = (
    "INSERT INTO market_version (market_id, valid, claim_hash, clause_hash, market_type, "
    "group_role, comparator, time_basis, tick_micros) "
    "VALUES (%s, %s::tstzrange, %s, %s, 'binary', 'MEMBER', 'EQ', 'instant', 10000)"
)

INSERT_DEAD_LETTER: Final[str] = (
    "INSERT INTO dead_letter (venue, payload_sha256, reason, detail, object_key, ts_recv_ms) "
    "VALUES (%s, %s, %s, 'detail', 'dlq/object.json', %s)"
)

ENUM_COLUMNS: tuple[tuple[str, str, Any], ...] = (
    ("market", "group_role", GroupRole),
    ("market", "group_semantics", GroupSemantics),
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
    ("pipeline_check", "mode", PipelineMode),
    ("dead_letter", "reason", DeadLetterReason),
)

IDENTITY_COLUMNS: Final[dict[str, dict[str, tuple[str, str, str | None]]]] = {
    "venue_event": {
        "enable_neg_risk": ("boolean", "YES", None),
        "neg_risk_augmented": ("boolean", "YES", None),
        "mutually_exclusive": ("boolean", "YES", None),
        "collateral_return_type": ("text", "YES", None),
    },
    "market": {
        "venue_event_id": ("text", "YES", None),
        "question_id": ("text", "YES", None),
        "neg_risk_market_id": ("text", "YES", None),
        "neg_risk_request_id": ("text", "YES", None),
        "group_cardinality": ("integer", "NO", "1"),
        "group_semantics": ("text", "NO", "'independent'::text"),
    },
}

IDENTITY_CHECKS: Final[tuple[tuple[str, str], ...]] = (
    ("market", "market_group_semantics_check"),
    ("market", "market_group_role_cardinality_check"),
)


def revisions(conn: psycopg.Connection[Any]) -> tuple[str, ...]:
    rows = conn.execute("SELECT version_num FROM alembic_version").fetchall()
    return tuple(sorted(str(row[0]) for row in rows))


def tables(conn: psycopg.Connection[Any]) -> tuple[str, ...]:
    rows = conn.execute(
        "SELECT relname FROM pg_class "
        "WHERE relkind IN ('r', 'p') AND relnamespace = 'public'::regnamespace"
    ).fetchall()
    return tuple(sorted(str(row[0]) for row in rows))


def extensions(conn: psycopg.Connection[Any]) -> tuple[str, ...]:
    rows = conn.execute("SELECT extname FROM pg_extension WHERE extname <> 'plpgsql'").fetchall()
    return tuple(sorted(str(row[0]) for row in rows))


def children(conn: psycopg.Connection[Any], table: str) -> tuple[str, ...]:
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


def run(conn: psycopg.Connection[Any], statement: str) -> None:
    # pi-lens-ignore: python-sql-injection
    conn.execute(cast(Any, statement))


def insert_version(
    conn: psycopg.Connection[Any],
    market_id: str,
    valid: str,
    claim_hash: str,
    clause_hash: str = CLAUSE_HASH,
) -> None:
    # pi-lens-ignore: python-sql-injection
    conn.execute(INSERT_VERSION, (market_id, valid, claim_hash, clause_hash))


def insert_dead_letter(
    conn: psycopg.Connection[Any], venue: str, sha: str, reason: str, ts_recv_ms: int
) -> None:
    # pi-lens-ignore: python-sql-injection
    conn.execute(INSERT_DEAD_LETTER, (venue, sha, reason, ts_recv_ms))


def create_children(conn: psycopg.Connection[Any], table: str, starts: tuple[date, ...]) -> None:
    for start in starts:
        run(conn, create_partition_sql(table, start))


def drop_children(conn: psycopg.Connection[Any], starts: tuple[date, ...]) -> None:
    for start in starts:
        child = child_name("trade", start)
        existing = conn.execute("SELECT to_regclass(%s)", (child,)).fetchone()
        if existing is not None and existing[0] is not None:
            run(conn, detach_sql(child))
            run(conn, drop_sql(child))


def relation_names(node: Any) -> set[str]:
    if isinstance(node, dict):
        found = {
            value
            for key, value in node.items()
            if key == "Relation Name" and isinstance(value, str)
        }
        return found | set().union(*(relation_names(value) for value in node.values()))
    if isinstance(node, list):
        return set().union(*(relation_names(value) for value in node))
    return set()


def values(spec: Any) -> set[str]:
    if isinstance(spec, type) and issubclass(spec, StrEnum):
        return {member.value for member in spec}
    return {str(argument) for argument in typing.get_args(spec)}


def live_identity_columns(
    conn: psycopg.Connection[Any], table: str
) -> dict[str, tuple[str, str, str | None]]:
    rows = conn.execute(
        "SELECT column_name, data_type, is_nullable, column_default "
        "FROM information_schema.columns "
        "WHERE table_schema = 'public' AND table_name = %s AND column_name = ANY(%s)",
        (table, sorted(IDENTITY_COLUMNS[table])),
    ).fetchall()
    return {
        str(name): (str(kind), str(nullable), None if default is None else str(default))
        for name, kind, nullable, default in rows
    }


def live_constraint_names(conn: psycopg.Connection[Any], table: str) -> set[str]:
    rows = conn.execute(
        "SELECT conname FROM pg_constraint WHERE conrelid = %s::regclass AND contype = 'c'",
        (table,),
    ).fetchall()
    return {str(row[0]) for row in rows}


def live_check_def(conn: psycopg.Connection[Any], table: str, name: str) -> str:
    row = conn.execute(
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
        "WHERE conname = %s AND conrelid = %s::regclass AND contype = 'c'",
        (name, table),
    ).fetchone()
    assert row is not None, f"{table} has no live CHECK named {name}"
    return str(row[0])


def live_check_literals(conn: psycopg.Connection[Any], table: str, column: str) -> set[str]:
    return set(re.findall(r"'([^']*)'", live_check_def(conn, table, f"{table}_{column}_check")))


def dotted(node: ast.expr) -> str:
    parts: list[str] = []
    current: ast.expr = node
    while isinstance(current, ast.Attribute):
        parts.append(current.attr)
        current = current.value
    if isinstance(current, ast.Name):
        parts.append(current.id)
    return ".".join(reversed(parts))


@pytest.mark.integration
@pytest.mark.postgres
def test_a_second_upgrade_head_changes_nothing(scratch_db: Any) -> None:
    with scratch_db.connection() as conn:
        before = (revisions(conn), tables(conn))
    assert before[0] != ()
    assert before[1] == tuple(sorted({*metadata.tables, "alembic_version"}))

    second = scratch_db.alembic("upgrade", "head")
    assert second.returncode == 0, second.stdout + second.stderr

    with scratch_db.connection() as conn:
        after = (revisions(conn), tables(conn))
    assert after == before


@pytest.mark.integration
@pytest.mark.postgres
def test_downgrade_to_base_then_upgrade_head_keeps_btree_gist(scratch_db: Any) -> None:
    down = scratch_db.alembic("downgrade", "base")
    assert down.returncode == 0, down.stdout + down.stderr
    with scratch_db.connection() as conn:
        assert revisions(conn) == ()
        assert tables(conn) == ("alembic_version",)
        assert extensions(conn) == ("btree_gist",)

    up = scratch_db.alembic("upgrade", "head")
    assert up.returncode == 0, up.stdout + up.stderr
    with scratch_db.connection() as conn:
        assert extensions(conn) == ("btree_gist",)
        assert tables(conn) == tuple(sorted({*metadata.tables, "alembic_version"}))


@pytest.mark.integration
@pytest.mark.postgres
def test_an_overlapping_version_is_rejected_while_a_touching_range_is_accepted(
    scratch_db: Any,
) -> None:
    market_id = "mkt_overlap_probe"
    with scratch_db.connection() as conn:
        conn.execute(
            "INSERT INTO market (market_id, venue, venue_market_id, market_type, group_role, "
            "status, group_cardinality) "
            "VALUES (%s, 'kalshi', 'KXPROBE', 'binary', 'MEMBER', 'ACTIVE', 2)",
            (market_id,),
        )
        try:
            insert_version(conn, market_id, "[2026-01-01,2026-02-01)", "hash_a")
            with pytest.raises(psycopg.errors.ExclusionViolation) as rejected:
                insert_version(conn, market_id, "[2026-01-15,2026-03-01)", "hash_b")
            assert rejected.value.sqlstate == "23P01"
            insert_version(conn, market_id, "[2026-02-01,2026-03-01)", "hash_c")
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
    market_id = "mkt_half_open_probe"
    with scratch_db.connection() as conn:
        conn.execute(
            "INSERT INTO market (market_id, venue, venue_market_id, market_type, group_role, "
            "status, group_cardinality) "
            "VALUES (%s, 'kalshi', 'KXHALF', 'binary', 'MEMBER', 'ACTIVE', 2)",
            (market_id,),
        )
        try:
            with pytest.raises(psycopg.errors.CheckViolation) as rejected:
                insert_version(conn, market_id, "[2026-01-01,2026-02-01]", "hash_x")
            assert rejected.value.sqlstate == "23514"
        finally:
            conn.execute("DELETE FROM market_version WHERE market_id = %s", (market_id,))
            conn.execute("DELETE FROM market WHERE market_id = %s", (market_id,))


@pytest.mark.integration
@pytest.mark.postgres
def test_a_window_query_prunes_to_exactly_one_partition(scratch_db: Any) -> None:
    starts = (date(2026, 3, 1), date(2026, 3, 2))
    with scratch_db.connection() as conn:
        create_children(conn, "trade", starts)
        try:
            assert children(conn, "trade") == ("trade_2026_03_01", "trade_2026_03_02")
            plan = conn.execute(
                "EXPLAIN (FORMAT JSON) SELECT venue, market_id FROM trade "
                "WHERE dt = DATE '2026-03-02'"
            ).fetchone()[0]
        finally:
            drop_children(conn, starts)
    assert relation_names(plan) == {"trade_2026_03_02"}


@pytest.mark.integration
@pytest.mark.postgres
def test_alembic_check_is_empty_with_a_fresh_partition_child(scratch_db: Any) -> None:
    with scratch_db.connection() as conn:
        create_children(conn, "trade", (date(2026, 3, 2),))
        create_children(conn, "raw_segment", (date(2026, 3, 1),))
        try:
            assert children(conn, "trade") == ("trade_2026_03_02",)
            assert children(conn, "raw_segment") == ("raw_segment_2026_03",)
            check = scratch_db.alembic("check")
            assert check.returncode == 0, check.stdout + check.stderr
        finally:
            drop_children(conn, (date(2026, 3, 2),))
            child = child_name("raw_segment", date(2026, 3, 1))
            run(conn, detach_sql(child))
            run(conn, drop_sql(child))


@pytest.mark.integration
@pytest.mark.postgres
def test_partition_maintenance_is_idempotent(scratch_db: Any) -> None:
    with scratch_db.connection() as conn:
        first = partition_maintenance(conn, now=NOW)
        after_first = {table: children(conn, table) for table in PARTITIONED}
        second = partition_maintenance(conn, now=NOW)
        after_second = {table: children(conn, table) for table in PARTITIONED}

    assert first.skipped is False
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
    assert after_second == after_first


@pytest.mark.integration
@pytest.mark.postgres
def test_a_childless_partitioned_parent_rejects_an_insert(scratch_db: Any) -> None:
    with scratch_db.connection() as conn:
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


@pytest.mark.integration
@pytest.mark.postgres
def test_lock_timeout_aborts_maintenance_instead_of_queueing(scratch_db: Any) -> None:
    with scratch_db.connection(autocommit=False) as blocker, scratch_db.connection() as conn:
        try:
            blocker.execute("LOCK TABLE raw_segment IN ACCESS EXCLUSIVE MODE")
            started = time.monotonic()
            with pytest.raises(psycopg.errors.LockNotAvailable) as aborted:
                partition_maintenance(conn, now=date(2031, 1, 1))
            elapsed = time.monotonic() - started
        finally:
            blocker.rollback()
    assert aborted.value.sqlstate == "55P03"
    assert 2.5 <= elapsed < 15.0, f"lock_timeout did not fire near 3 s: {elapsed:.1f}s"


@pytest.mark.integration
@pytest.mark.postgres
def test_every_enum_check_on_the_live_schema_matches_its_python_enum(scratch_db: Any) -> None:
    with scratch_db.connection() as conn:
        for table, column, spec in ENUM_COLUMNS:
            actual = live_check_literals(conn, table, column)
            assert actual == values(spec), (
                f"{table}.{column}: live {sorted(actual)} != enum {sorted(values(spec))}"
            )


def test_every_enum_constraint_is_listed_in_enum_columns() -> None:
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


def test_no_revision_drops_a_table_outside_the_metadata() -> None:
    destinations = set(metadata.tables)
    offenders: list[str] = []
    calls = 0
    revisions = sorted(VERSIONS.glob("*.py"))
    for path in revisions:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or dotted(node.func) not in {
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
                offenders.append(f"{path.name}: {dotted(node.func)}({first.value!r})")
    assert offenders == []
    assert revisions, "no revision files were found, so this gate proves nothing"
    assert calls > 0, "the scan found no drop calls, so this gate proves nothing"


@pytest.mark.integration
@pytest.mark.postgres
def test_a_unique_omitting_the_partition_key_is_uncreatable(scratch_db: Any) -> None:
    with scratch_db.connection() as conn:
        with pytest.raises(psycopg.errors.FeatureNotSupported) as rejected:
            conn.execute(
                "CREATE TABLE unique_without_dt_probe (venue text NOT NULL, dt date NOT NULL, "
                "UNIQUE (venue)) PARTITION BY RANGE (dt)"
            )
        assert rejected.value.sqlstate == "0A000"
        assert conn.execute("SELECT to_regclass('unique_without_dt_probe')").fetchone()[0] is None


@pytest.mark.integration
@pytest.mark.postgres
def test_every_unique_on_a_partitioned_parent_lists_dt(scratch_db: Any) -> None:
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
        if "dt" not in unique_columns(str(definition))
    }
    assert missing == {}


def unique_columns(definition: str) -> tuple[str, ...]:
    inner = definition.partition("(")[2].rpartition(")")[0]
    return tuple(part.strip() for part in inner.split(","))


def module_constants(path: Path) -> dict[str, str]:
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


def revision_header(path: Path) -> dict[str, object]:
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


def executed_constants(path: Path, function: str) -> tuple[str, ...]:
    constants = module_constants(path)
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


def test_the_revision_chain_is_linear_and_ends_at_0006() -> None:
    headers: dict[str, dict[str, Any]] = {
        path.name: revision_header(path) for path in sorted(VERSIONS.glob("*.py"))
    }
    by_revision: dict[str, tuple[str, dict[str, Any]]] = {
        str(header["revision"]): (name, header) for name, header in headers.items()
    }

    assert set(by_revision) == {"0001", "0002", "0003", "0004", "0005", "0006"}
    assert by_revision["0001"][1]["down_revision"] is None
    assert by_revision["0002"][1]["down_revision"] == "0001"
    assert by_revision["0003"][1]["down_revision"] == "0002"
    assert by_revision["0004"][1]["down_revision"] == "0003"
    assert by_revision["0005"][1]["down_revision"] == "0004"
    assert by_revision["0006"][1]["down_revision"] == "0005"

    referenced = {header["down_revision"] for header in headers.values()}
    heads = set(by_revision) - referenced
    assert heads == {"0006"}, f"expected exactly one head (0006), found {sorted(heads)}"


@pytest.mark.integration
@pytest.mark.postgres
def test_downgrade_to_0003_then_upgrade_head_succeeds(scratch_db: Any) -> None:
    down = scratch_db.alembic("downgrade", "0003")
    assert down.returncode == 0, down.stdout + down.stderr
    with scratch_db.connection() as conn:
        assert revisions(conn) == ("0003",)
        assert "ingest_checkpoint" not in tables(conn)
    up = scratch_db.alembic("upgrade", "head")
    assert up.returncode == 0, up.stdout + up.stderr
    with scratch_db.connection() as conn:
        assert revisions(conn) == ("0006",)
        assert "ingest_checkpoint" in tables(conn)
        assert "dead_letter" in tables(conn)


@pytest.mark.integration
@pytest.mark.postgres
def test_downgrade_to_0004_then_upgrade_head_succeeds(scratch_db: Any) -> None:
    down = scratch_db.alembic("downgrade", "0004")
    assert down.returncode == 0, down.stdout + down.stderr
    with scratch_db.connection() as conn:
        assert revisions(conn) == ("0004",)
        for table in IDENTITY_COLUMNS:
            assert live_identity_columns(conn, table) == {}, table
        for table, name in IDENTITY_CHECKS:
            assert name not in live_constraint_names(conn, table), name
    up = scratch_db.alembic("upgrade", "head")
    assert up.returncode == 0, up.stdout + up.stderr
    with scratch_db.connection() as conn:
        assert revisions(conn) == ("0006",)
        for table, expected in IDENTITY_COLUMNS.items():
            assert live_identity_columns(conn, table) == expected, table
        for table, name in IDENTITY_CHECKS:
            assert name in live_constraint_names(conn, table), name


def test_0005_adds_the_checks_under_the_names_the_metadata_builds() -> None:
    revision = VERSIONS / "0005_identity_columns.py"
    upgrade = executed_constants(revision, "upgrade")
    added = [
        statement
        for statement in upgrade
        if "ADD CONSTRAINT" in statement and " CHECK (" in statement
    ]

    declared = {
        str(constraint.name): str(constraint.sqltext)
        for constraint in metadata.tables["market"].constraints
        if isinstance(constraint, sa.CheckConstraint)
    }
    checked: dict[str, str] = {}
    for statement in added:
        match = re.search(r"ADD CONSTRAINT (\S+) CHECK \((.*)\)$", statement)
        assert match is not None, f"cannot read the ADD CONSTRAINT statement: {statement!r}"
        checked[match.group(1)] = match.group(2)

    assert checked == {
        name: condition
        for name, condition in declared.items()
        if name in {"market_group_semantics_check", "market_group_role_cardinality_check"}
    }


@pytest.mark.integration
@pytest.mark.postgres
def test_0004_backfills_observed_at_ms_and_mode_for_existing_rows(scratch_db: Any) -> None:
    marker = "probe_0004_backfill"
    down = scratch_db.alembic("downgrade", "0003")
    assert down.returncode == 0, down.stdout + down.stderr
    try:
        with scratch_db.connection() as conn:
            conn.execute(
                "INSERT INTO pipeline_check (check_name, partition_key, status, created_at) "
                "VALUES (%s, 'probe', 'OK', TIMESTAMPTZ '2026-01-02 03:04:05.678+00')",
                (marker,),
            )
        up = scratch_db.alembic("upgrade", "head")
        assert up.returncode == 0, up.stdout + up.stderr
        with scratch_db.connection() as conn:
            row = conn.execute(
                "SELECT observed_at_ms, mode, "
                "(extract(epoch from created_at) * 1000)::bigint "
                "FROM pipeline_check WHERE check_name = %s",
                (marker,),
            ).fetchone()
            assert row is not None
            observed_at_ms, mode, expected = row
            assert observed_at_ms == expected
            assert mode == "LIVE"
            not_null = conn.execute(
                "SELECT count(*) FROM information_schema.columns "
                "WHERE table_name = 'pipeline_check' AND column_name = 'observed_at_ms' "
                "AND is_nullable = 'NO'"
            ).fetchone()
            assert not_null == (1,)
    finally:
        with scratch_db.connection() as conn:
            conn.execute("DELETE FROM pipeline_check WHERE check_name = %s", (marker,))
        restored = scratch_db.alembic("upgrade", "head")
        assert restored.returncode == 0, restored.stdout + restored.stderr


def test_0004_adds_the_mode_check_under_the_name_the_metadata_builds() -> None:
    revision = VERSIONS / "0004_pipeline_check_and_ingest_checkpoint.py"
    upgrade = executed_constants(revision, "upgrade")
    add = next(
        statement
        for statement in upgrade
        if "ADD CONSTRAINT" in statement and " CHECK (" in statement
    )

    match = re.search(r"ADD CONSTRAINT (\S+) CHECK \((.*)\)$", add)
    assert match is not None, f"cannot read the ADD CONSTRAINT statement: {add!r}"
    name, condition = match.group(1), match.group(2)

    declared = {
        str(constraint.name): str(constraint.sqltext)
        for constraint in metadata.tables["pipeline_check"].constraints
        if isinstance(constraint, sa.CheckConstraint)
    }
    assert name in declared, f"0004 creates {name}, which the metadata does not declare"
    assert condition == declared[name], (
        f"0004 checks {condition!r} but the metadata checks {declared[name]!r}"
    )


def test_0003_adds_the_check_under_the_name_the_metadata_builds() -> None:
    revision = VERSIONS / "0003_age_basis_and_sha256_checks.py"
    upgrade = executed_constants(revision, "upgrade")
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
    column = metadata.tables["book_head"].c.age_basis
    assert isinstance(column.server_default, sa.DefaultClause), column.server_default
    declared_default = str(column.server_default.arg)
    assert declared_default == "'VENUE'", declared_default

    revision = VERSIONS / "0003_age_basis_and_sha256_checks.py"
    upgrade = executed_constants(revision, "upgrade")
    set_default = next(
        statement
        for statement in upgrade
        if "SET DEFAULT" in statement and "age_basis" in statement
    )

    assert set_default.endswith(f"SET DEFAULT {declared_default}")
    assert set_default.startswith("ALTER TABLE book_head ALTER COLUMN age_basis")


def test_alembic_does_not_compare_check_constraint_text_at_all() -> None:
    context = MigrationContext.configure(dialect_name="postgresql")
    impl = context.impl
    assert impl is not None

    metadata_side = sa.CheckConstraint("sha256 ~ '^[0-9a-f]{64}$'", name="probe_check")
    differently_worded = sa.CheckConstraint("1 = 1", name="probe_check")

    assert impl.compare_check_constraint(metadata_side, differently_worded).is_equal


def test_0003_downgrade_is_the_exact_inverse_of_upgrade() -> None:
    fallback = VERSIONS / "0001_initial.py"
    source = fallback.read_text(encoding="utf-8")
    assert '"age_basis"' in source and "'RECEIVE'" in source, (
        "0001 no longer declares the RECEIVE default, so this inverse check is stale"
    )

    revision = VERSIONS / "0003_age_basis_and_sha256_checks.py"
    upgrade = executed_constants(revision, "upgrade")
    downgrade = executed_constants(revision, "downgrade")

    added = next(statement for statement in upgrade if "ADD CONSTRAINT" in statement)
    dropped = next(statement for statement in downgrade if "DROP CONSTRAINT" in statement)
    name = re.search(r"ADD CONSTRAINT (\S+) CHECK", added)
    assert name is not None
    assert dropped.endswith(f"DROP CONSTRAINT {name.group(1)}")
    assert dropped.startswith("ALTER TABLE book_snapshot_index")

    restored = next(statement for statement in downgrade if "SET DEFAULT" in statement)
    assert restored.endswith("SET DEFAULT 'RECEIVE'")
    assert restored.startswith("ALTER TABLE book_head ALTER COLUMN age_basis")

    def subjects(statements: tuple[str, ...]) -> set[str]:
        return {
            re.sub(r"^ALTER TABLE (\S+) .*", r"\1", statement)
            for statement in statements
            if statement.startswith("ALTER TABLE")
        }

    assert subjects(upgrade) == subjects(downgrade) == {"book_head", "book_snapshot_index"}


def test_0003_uses_only_statement_forms_postgresql_accepts() -> None:
    revision = VERSIONS / "0003_age_basis_and_sha256_checks.py"
    statements = executed_constants(revision, "upgrade") + executed_constants(revision, "downgrade")

    for statement in statements:
        assert "CONCURRENTLY" not in statement, statement
        assert "NOT VALID" not in statement, statement
        assert statement.split()[0] in {"SET", "ALTER"}, statement


def test_0006_adds_the_clause_hash_check_under_the_name_the_metadata_builds() -> None:
    revision = VERSIONS / "0006_silver_normalization.py"
    upgrade = executed_constants(revision, "upgrade")
    added = [
        statement
        for statement in upgrade
        if "ADD CONSTRAINT" in statement and " CHECK (" in statement
    ]

    declared = {
        str(constraint.name): str(constraint.sqltext)
        for constraint in metadata.tables["market_version"].constraints
        if isinstance(constraint, sa.CheckConstraint)
    }
    checked: dict[str, str] = {}
    for statement in added:
        match = re.search(r"ADD CONSTRAINT (\S+) CHECK \((.*)\)$", statement)
        assert match is not None, f"cannot read the ADD CONSTRAINT statement: {statement!r}"
        checked[match.group(1)] = match.group(2)

    names = {
        "market_version_clause_hash_check",
        "market_version_comparator_check",
        "market_version_cap_threshold_micros_check",
    }
    assert checked == {name: declared[name] for name in names}
    assert checked["market_version_comparator_check"] == (
        "comparator IN ('EQ', 'GE', 'GT', 'LE', 'LT', 'BETWEEN')"
    )
    assert checked["market_version_cap_threshold_micros_check"] == (
        "(comparator = 'BETWEEN' AND threshold_micros IS NOT NULL "
        "AND cap_threshold_micros IS NOT NULL AND threshold_micros < cap_threshold_micros) "
        "OR (comparator <> 'BETWEEN' AND cap_threshold_micros IS NULL)"
    )


def test_0006_creates_the_dead_letter_checks_the_metadata_declares() -> None:
    revision = VERSIONS / "0006_silver_normalization.py"
    tree = ast.parse(revision.read_text(encoding="utf-8"))
    named = {
        keyword.value.value
        for call in ast.walk(tree)
        if isinstance(call, ast.Call)
        for keyword in call.keywords
        if keyword.arg == "name"
        and isinstance(keyword.value, ast.Constant)
        and isinstance(keyword.value.value, str)
        and keyword.value.value.startswith("dead_letter_")
        and keyword.value.value.endswith("_check")
    }
    declared = {
        str(constraint.name)
        for constraint in metadata.tables["dead_letter"].constraints
        if isinstance(constraint, sa.CheckConstraint)
    }

    assert named == declared


@pytest.mark.integration
@pytest.mark.postgres
def test_downgrade_to_0005_then_upgrade_head_succeeds(scratch_db: Any) -> None:
    down = scratch_db.alembic("downgrade", "0005")
    assert down.returncode == 0, down.stdout + down.stderr
    with scratch_db.connection() as conn:
        assert revisions(conn) == ("0005",)
        assert "dead_letter" not in tables(conn)
        clause_hash = conn.execute(
            "SELECT count(*) FROM information_schema.columns "
            "WHERE table_name = 'market_version' AND column_name = 'clause_hash'"
        ).fetchone()
        assert clause_hash == (0,)

    up = scratch_db.alembic("upgrade", "head")
    assert up.returncode == 0, up.stdout + up.stderr
    with scratch_db.connection() as conn:
        assert revisions(conn) == ("0006",)
        assert "dead_letter" in tables(conn)
        column = conn.execute(
            "SELECT data_type, is_nullable FROM information_schema.columns "
            "WHERE table_name = 'market_version' AND column_name = 'clause_hash'"
        ).fetchone()
        assert column == ("text", "NO")
        assert live_constraint_names(conn, "dead_letter") >= {
            "dead_letter_payload_sha256_check",
            "dead_letter_reason_check",
            "dead_letter_ts_recv_ms_check",
        }
        assert live_constraint_names(conn, "market_version") >= {"market_version_clause_hash_check"}


@pytest.mark.integration
@pytest.mark.postgres
def test_0006_creates_the_checks_under_the_names_the_metadata_builds(scratch_db: Any) -> None:
    expected = {
        "market_version": ("market_version_clause_hash_check",),
        "dead_letter": (
            "dead_letter_payload_sha256_check",
            "dead_letter_reason_check",
            "dead_letter_ts_recv_ms_check",
        ),
    }
    with scratch_db.connection() as conn:
        for table, names in expected.items():
            live = live_constraint_names(conn, table)
            for name in names:
                declared = {
                    str(constraint.name)
                    for constraint in metadata.tables[table].constraints
                    if isinstance(constraint, sa.CheckConstraint)
                }
                assert name in declared, f"{name} is not declared on {table} in the metadata"
                assert name in live, f"{table} is missing {name}; it has {sorted(live)}"

        assert live_check_literals(conn, "dead_letter", "reason") == values(DeadLetterReason)
        assert live_check_literals(conn, "dead_letter", "payload_sha256") == {"^[0-9a-f]{64}$"}
        assert live_check_literals(conn, "market_version", "clause_hash") == {
            "^v[0-9]+:[0-9a-f]{64}$"
        }
        ts_check = live_check_def(conn, "dead_letter", "dead_letter_ts_recv_ms_check")
        assert "ts_recv_ms >= 0" in ts_check, ts_check


@pytest.mark.integration
@pytest.mark.postgres
def test_alembic_check_is_clean_at_head_with_dead_letter(scratch_db: Any) -> None:
    head = scratch_db.alembic("upgrade", "head")
    assert head.returncode == 0, head.stdout + head.stderr

    check = scratch_db.alembic("check")
    output = check.stdout + check.stderr
    assert check.returncode == 0, output
    assert "No new upgrade operations detected" in output, output


@pytest.mark.integration
@pytest.mark.postgres
def test_a_dead_letter_row_with_a_bad_reason_or_sha_is_rejected(scratch_db: Any) -> None:
    venue = "kalshi"
    sha = "c" * 64
    with scratch_db.connection() as conn:
        conn.execute("DELETE FROM dead_letter WHERE venue = %s", (venue,))
        try:
            with pytest.raises(psycopg.errors.CheckViolation) as bad_reason:
                insert_dead_letter(conn, venue, sha, "BOGUS", 1_000)
            assert bad_reason.value.sqlstate == "23514"

            for bad_sha in ("NOT-A-SHA256", "C" * 64, "c" * 63, "c" * 65, "", "g" * 64):
                with pytest.raises(psycopg.errors.CheckViolation) as bad:
                    insert_dead_letter(conn, venue, bad_sha, "UNKNOWN_TICK", 1_000)
                assert bad.value.sqlstate == "23514", bad_sha

            with pytest.raises(psycopg.errors.CheckViolation) as bad_ts:
                insert_dead_letter(conn, venue, sha, "UNKNOWN_TICK", -1)
            assert bad_ts.value.sqlstate == "23514"

            rejected = conn.execute(
                "SELECT count(*) FROM dead_letter WHERE venue = %s", (venue,)
            ).fetchone()
            assert rejected == (0,)

            insert_dead_letter(conn, venue, sha, "UNKNOWN_TICK", 1_000)
            with pytest.raises(psycopg.errors.UniqueViolation) as duplicate:
                insert_dead_letter(conn, venue, sha, "INVALID_CLAIM", 2_000)
            assert duplicate.value.sqlstate == "23505"

            rows = conn.execute(
                "SELECT reason, ts_recv_ms FROM dead_letter WHERE venue = %s", (venue,)
            ).fetchall()
            assert rows == [("UNKNOWN_TICK", 1_000)]
        finally:
            conn.execute("DELETE FROM dead_letter WHERE venue = %s", (venue,))


@pytest.mark.integration
@pytest.mark.postgres
def test_a_market_version_row_with_a_malformed_clause_hash_is_rejected(scratch_db: Any) -> None:
    market_id = "mkt_clause_hash_probe"
    valid_sha = "a" * 64
    with scratch_db.connection() as conn:
        conn.execute(
            "INSERT INTO market (market_id, venue, venue_market_id, market_type, group_role, "
            "status, group_cardinality) "
            "VALUES (%s, 'kalshi', 'KXCLAUSE', 'binary', 'MEMBER', 'ACTIVE', 2)",
            (market_id,),
        )
        try:
            malformed = (
                "",
                "not-a-hash",
                "v1:",
                f"v1:{'z' * 64}",
                f"V1:{valid_sha}",
                f"v1:{'A' * 64}",
                f"v1:{'a' * 63}",
                f"v1:{'a' * 65}",
                f"1:{valid_sha}",
                f"v1:{valid_sha} ",
                f" {valid_sha}",
            )
            for bad in malformed:
                with pytest.raises(psycopg.errors.CheckViolation) as rejected:
                    insert_version(
                        conn, market_id, "[2026-01-01,2026-02-01)", "hash_probe", clause_hash=bad
                    )
                assert rejected.value.sqlstate == "23514", bad

            rejected_count = conn.execute(
                "SELECT count(*) FROM market_version WHERE market_id = %s", (market_id,)
            ).fetchone()
            assert rejected_count == (0,)

            insert_version(
                conn,
                market_id,
                "[2026-01-01,2026-02-01)",
                "hash_probe",
                clause_hash=f"v1:{valid_sha}",
            )
            insert_version(
                conn,
                market_id,
                "[2026-02-01,2026-03-01)",
                "hash_probe_2",
                clause_hash=f"v12:{'f' * 64}",
            )
            rows = conn.execute(
                "SELECT clause_hash FROM market_version WHERE market_id = %s ORDER BY lower(valid)",
                (market_id,),
            ).fetchall()
            assert [str(row[0]) for row in rows] == [f"v1:{valid_sha}", f"v12:{'f' * 64}"]
        finally:
            conn.execute("DELETE FROM market_version WHERE market_id = %s", (market_id,))
            conn.execute("DELETE FROM market WHERE market_id = %s", (market_id,))


INSERT_BETWEEN_VERSION: Final[str] = (
    "INSERT INTO market_version (market_id, valid, claim_hash, clause_hash, market_type, "
    "group_role, comparator, threshold_micros, cap_threshold_micros, time_basis, tick_micros) "
    "VALUES (%s, %s::tstzrange, %s, %s, 'binary', 'MEMBER', 'BETWEEN', 30, 40, 'instant', 10000)"
)


@pytest.mark.integration
@pytest.mark.postgres
def test_0006_downgrade_restores_the_five_literal_comparator_check(scratch_db: Any) -> None:
    down = scratch_db.alembic("downgrade", "0005")
    assert down.returncode == 0, down.stdout + down.stderr
    with scratch_db.connection() as conn:
        assert revisions(conn) == ("0005",)
        assert live_check_literals(conn, "market_version", "comparator") == {
            "EQ",
            "GE",
            "GT",
            "LE",
            "LT",
        }
        assert "market_version_cap_threshold_micros_check" not in live_constraint_names(
            conn, "market_version"
        )
        cap = conn.execute(
            "SELECT count(*) FROM information_schema.columns "
            "WHERE table_name = 'market_version' AND column_name = 'cap_threshold_micros'"
        ).fetchone()
        assert cap == (0,)

    up = scratch_db.alembic("upgrade", "head")
    assert up.returncode == 0, up.stdout + up.stderr
    with scratch_db.connection() as conn:
        assert revisions(conn) == ("0006",)
        assert live_check_literals(conn, "market_version", "comparator") == {
            "EQ",
            "GE",
            "GT",
            "LE",
            "LT",
            "BETWEEN",
        }
        assert "market_version_cap_threshold_micros_check" in live_constraint_names(
            conn, "market_version"
        )
        cap = conn.execute(
            "SELECT data_type, is_nullable FROM information_schema.columns "
            "WHERE table_name = 'market_version' AND column_name = 'cap_threshold_micros'"
        ).fetchone()
        assert cap == ("bigint", "YES")


@pytest.mark.integration
@pytest.mark.postgres
def test_a_between_row_stops_the_0006_downgrade_instead_of_losing_its_cap(
    scratch_db: Any,
) -> None:
    market_id = "mkt_between_downgrade_probe"
    with scratch_db.connection() as conn:
        conn.execute(
            "INSERT INTO market (market_id, venue, venue_market_id, market_type, group_role, "
            "status, group_cardinality) "
            "VALUES (%s, 'kalshi', 'KXBETWEEN', 'binary', 'MEMBER', 'ACTIVE', 2)",
            (market_id,),
        )
        try:
            # pi-lens-ignore: python-sql-injection
            conn.execute(
                INSERT_BETWEEN_VERSION,
                (market_id, "[2026-01-01,2026-02-01)", "hash_probe", CLAUSE_HASH),
            )
            down = scratch_db.alembic("downgrade", "0005")
            assert down.returncode != 0, (
                "the downgrade passed while a BETWEEN row held a cap: " + down.stdout + down.stderr
            )
            with scratch_db.connection() as check:
                assert revisions(check) == ("0006",)
                cap = check.execute(
                    "SELECT cap_threshold_micros FROM market_version WHERE market_id = %s",
                    (market_id,),
                ).fetchone()
                assert cap == (40,), "a failed downgrade must roll back the dropped column"
        finally:
            with scratch_db.connection() as cleanup:
                cleanup.execute("DELETE FROM market_version WHERE market_id = %s", (market_id,))
                cleanup.execute("DELETE FROM market WHERE market_id = %s", (market_id,))

    restored = scratch_db.alembic("upgrade", "head")
    assert restored.returncode == 0, restored.stdout + restored.stderr
    with scratch_db.connection() as conn:
        assert revisions(conn) == ("0006",)
