"""Partition registry, child names, DDL emitters and the maintenance runner.

Source: the anchor's `PARTITION INTERVAL AND RETENTION` block (lines 258-267) and
Phase 4 decisions D-P4-01, D-P4-02, D-P4-03, D-P4-04, D-P4-05, D-P4-09.

Five facts this module owns, so no caller restates them:

* **One child-name definition** (D-P4-01). `child_name`, `is_child_name` and the
  Alembic fence in `env.py` all read the same pattern, built per registry entry.
  A daily child is `trade_2026_03_02`; a monthly child is `raw_segment_2026_03`.
  Nothing outside the registry is ever a child, so `market_2026_03` is not one.
  The pattern is the fence; calendar validity is a second question, asked only where a
  name is turned into bounds. `trade_2026_13_01` is fenced — a name PostgreSQL accepts,
  so a live partition can carry it — but planning cannot place it and never touches it.
* **Retention has one owner** (D-P4-02): `Settings`, read through a callable at
  call time. No `Settings()` is constructed at import of this module, because
  `pme.store.schema` imports it and `alembic/env.py` imports that, and a migration
  must run with only `POSTGRES_DB`/`POSTGRES_DSN` in the environment.
* **The run is one transaction under an xact-scoped advisory lock** (D-P4-03), with
  `lock_timeout` bounded inside it (D-P4-04). Plain `DETACH` then `DROP`, never
  `DETACH PARTITION CONCURRENTLY`: that form refuses a transaction block, so it
  would force `autocommit_block()` and release the guard mid-run.
* **Bounds are `date` literals** (D-P4-05). `ts_recv_ms` never enters a name or a
  bound; `dt` is the partition key everywhere.
* **The window overshoots by up to one partition.** A child is dropped when its
  upper bound is `<= now - retention`, so rows younger than the retention window
  can survive in the newest kept child for as long as one interval. That is the
  price of dropping whole partitions instead of deleting rows; the window is never
  shorter than retention and never more than one interval longer.

Identifiers reach SQL through `psycopg.sql.Identifier` and bounds through `sql.Literal`.
The reason is a type, not a worry: psycopg types `execute` to accept only a
`LiteralString` or a `Composable`, which is how it proves the text carries no caller
input, and a plain f-string is neither. The safety argument is structural on top of
that — every identifier is a frozen registry name plus a `date`, reachable only through
a registry lookup that raises `KeyError` — but the composition is what says so.
"""

import argparse
import functools
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from typing import Any

import psycopg
from psycopg.pq import TransactionStatus
from psycopg.sql import SQL, Composed, Identifier, Literal

# Advisory lock key. `hashtext` folds it to int4, which the one-argument
# `pg_try_advisory_xact_lock` accepts; the lock dies with the transaction.
LOCK_KEY = "pme.partition_maintenance"

# The rejection floor for `interval <= retention` (D-P4-02, anchor line 258). A month
# is at most 31 days wide, so a monthly child can span 31 days and a retention under
# 31 days cannot be honoured without cutting a live window. Conservative on purpose:
# February at 28 days is the only month that would pass with less.
MONTH_MAX_DAYS = 31

# A child name is four digits, so a mistyped year (`0026` for `2026`) makes the refill span
# two millennia: `plan_window` measured 24,003 creates for such a name. Every one runs inside
# the maintenance transaction holding `ACCESS EXCLUSIVE` on the parent, which blocks capture
# for the whole run, and `lock_timeout` cannot help because the lock is taken once and held.
# So the span is capped and the remainder is reported in `Window.deferred`; the next run plans
# again against the children that by then exist, so nothing is lost, only deferred.
MAX_CREATE_PER_RUN = 24

# The setting that carries each table's retention, named so the one error message that
# tells an operator what to raise cannot name a variable that does not exist.
RETENTION_SETTING: Mapping[str, str] = {
    "book_snapshot_index": "RETENTION_DAYS_BOOK_INDEX",
    "trade": "RETENTION_DAYS_TRADE",
}


class Interval(StrEnum):
    """Cadence of a partitioned parent. Drives the child name and the bound width."""

    MONTHLY = "monthly"
    DAILY = "daily"


@dataclass(frozen=True, slots=True)
class PartitionedTable:
    """One partitioned parent. `retention_days` is a callable, never a literal (D-P4-02)."""

    name: str
    interval: Interval
    retention_days: Callable[[], int | None]


def _retention_book_index() -> int | None:
    # Imported inside the body so that importing this module never builds `Settings`
    # (D-P4-02, D-P4-07): `alembic/env.py` reaches this module through `pme.store.schema`
    # with no fail-closed keys in the environment.
    from pme.platform.settings import settings

    return settings.retention_days_book_index


def _retention_trade() -> int | None:
    from pme.platform.settings import settings

    return settings.retention_days_trade


def _retention_none() -> int | None:
    """Retained indefinitely: the anchor's "MONTHLY retain indefinitely" rows."""
    return None


# Registry order is creation order in a maintenance run, parents before the bulk
# tables that Phase 5 and Phase 6 write. Typed `Mapping` so nothing mutates it in
# production code; a test swaps an entry with `monkeypatch.setitem`.
PARTITIONED: Mapping[str, PartitionedTable] = {
    "raw_segment": PartitionedTable("raw_segment", Interval.MONTHLY, _retention_none),
    "book_snapshot_index": PartitionedTable(
        "book_snapshot_index", Interval.DAILY, _retention_book_index
    ),
    "trade": PartitionedTable("trade", Interval.DAILY, _retention_trade),
    "resolution": PartitionedTable("resolution", Interval.MONTHLY, _retention_none),
}


@dataclass(frozen=True, slots=True)
class Window:
    """What one maintenance run must do for one table. Both tuples are sorted.

    `deferred` counts the partitions this run planned but did not list because
    `MAX_CREATE_PER_RUN` capped the span. It is reported rather than dropped silently: a
    non-zero value on a run whose `create` is full is the signature of a typo'd year.
    """

    create: tuple[date, ...]
    drop: tuple[str, ...]
    deferred: int = 0


@dataclass(frozen=True, slots=True)
class MaintenanceResult:
    """What a run did. `skipped` means another runner held the advisory lock."""

    created: tuple[str, ...]
    dropped: tuple[str, ...]
    analyzed: tuple[str, ...]
    skipped: bool
    deferred: int = 0


def _table(table: str) -> PartitionedTable:
    """The registry entry, or `KeyError` naming the asked-for table."""
    try:
        return PARTITIONED[table]
    except KeyError:
        raise KeyError(f"unknown partitioned table: {table!r}") from None


@functools.cache
def _child_pattern(name: str, interval: Interval) -> re.Pattern[str]:
    """The one child-name definition (D-P4-01). Anchored to one table's cadence."""
    stem = re.escape(name)
    if interval is Interval.MONTHLY:
        return re.compile(rf"{stem}_(\d{{4}})_(\d{{2}})")
    return re.compile(rf"{stem}_(\d{{4}})_(\d{{2}})_(\d{{2}})")


def _child_shape(spec: PartitionedTable, name: str) -> bool:
    """True when `name` has that table's child pattern. The fence, and nothing else.

    Pattern only: `trade_2026_13_01` is a child here even though no calendar has a
    thirteenth month. D-P4-01 specifies a name *pattern* per cadence, and the fence must
    cover every name PostgreSQL will let a `PARTITION OF` take, because the name it must
    not propose dropping is whatever is actually attached.
    """
    return _child_pattern(spec.name, spec.interval).fullmatch(name) is not None


def _child_start(spec: PartitionedTable, name: str) -> date | None:
    """The partition start a child name encodes, or `None` when it encodes no real one.

    Shape **and** a real `date`, because the caller computes partition bounds from it.
    """
    match = _child_pattern(spec.name, spec.interval).fullmatch(name)
    if match is None:
        return None
    year, month = int(match[1]), int(match[2])
    day = int(match[3]) if spec.interval is Interval.DAILY else 1
    try:
        return date(year, month, day)
    except ValueError:
        # `trade_2026_13_01` is fenced but has no bounds, so planning cannot place it.
        return None


def partition_start(table: str, when: date) -> date:
    """The first `dt` of the partition holding `when`."""
    spec = _table(table)
    if spec.interval is Interval.MONTHLY:
        return when.replace(day=1)
    return when


def next_start(table: str, start: date) -> date:
    """The exclusive upper bound of the partition starting at `start`."""
    spec = _table(table)
    if spec.interval is Interval.MONTHLY:
        return date(start.year + start.month // 12, start.month % 12 + 1, 1)
    return start + timedelta(days=1)


def child_name(table: str, start: date) -> str:
    """`<table>_<YYYY>_<MM>` monthly, `<table>_<YYYY>_<MM>_<DD>` daily."""
    spec = _table(table)
    if spec.interval is Interval.MONTHLY:
        return f"{spec.name}_{start.year:04d}_{start.month:02d}"
    return f"{spec.name}_{start.year:04d}_{start.month:02d}_{start.day:02d}"


def is_child_name(table: str, name: str) -> bool:
    """True when `name` has that table's child pattern at that table's cadence."""
    return _child_shape(_table(table), name)


def is_partition_child(name: str) -> bool:
    """True when `name` has any registered table's child pattern. The Alembic fence."""
    return any(_child_shape(spec, name) for spec in PARTITIONED.values())


def _validate_window(table: str) -> PartitionedTable:
    """Reject `interval > retention` by name; a window shorter than one child lies.

    Compared in days, with `MONTH_MAX_DAYS` as the conservative width of a month.
    """
    spec = _table(table)
    retention = spec.retention_days()
    if retention is None:
        return spec
    floor = MONTH_MAX_DAYS if spec.interval is Interval.MONTHLY else 1
    if retention < floor:
        raise ValueError(
            f"{spec.name}: a {spec.interval.value} partition spans up to {floor} days and "
            f"retention is {retention} days, so the retention window cannot be honoured; "
            f"raise {RETENTION_SETTING.get(spec.name, 'the retention setting')} to at least "
            f"{floor} or use a shorter interval"
        )
    return spec


def plan_window(table: str, now: date, existing: Iterable[str]) -> Window:
    """Create every missing partition through the next one; drop what is past retention.

    `existing` holds child names (anything not a child of `table` is ignored). The
    create span runs from the earliest of the existing children and `now`'s own partition —
    so a gap left by a skipped run is refilled and today is never skipped — to
    `next_start(partition_start(now))` inclusive, minus partitions whose whole range is
    already past retention (creating one only to drop it is churn).

    A child is dropped when its upper bound is `<= now - retention`, so a child whose
    upper bound is exactly `now - retention` goes. Retention `None` never drops. Because a
    whole child goes at once, the surviving window overshoots by up to one partition: at
    most one interval of rows younger than retention stays until that child's turn comes.
    """
    spec = _validate_window(table)
    starts = set()
    for name in existing:
        start = _child_start(spec, name)
        if start is not None:
            starts.add(start)

    retention = spec.retention_days()
    cutoff = None if retention is None else now - timedelta(days=retention)

    period = partition_start(table, now)
    # `period` is always in the span: a hand-created child in the future would otherwise
    # push the start past today, and today's first INSERT would fail with "no partition".
    baseline = min(starts | {period})
    last = next_start(table, period)

    candidates: list[date] = []
    cursor = baseline
    while cursor <= last:
        if cursor not in starts and (cutoff is None or next_start(table, cursor) > cutoff):
            candidates.append(cursor)
        cursor = next_start(table, cursor)

    # `MAX_CREATE_PER_RUN` bounds the span before it becomes thousands of DDL statements in
    # one `ACCESS EXCLUSIVE` transaction (see the constant). Two partitions are mandatory and
    # get the budget first: `period` is today's, so deferring it fails today's INSERT, and
    # `last` is the next one, so deferring it fails every INSERT between the rollover and the
    # next maintenance run — the docstring above promises "through the next one". The rest of
    # the budget goes to the oldest part of the gap.
    create = candidates
    if len(candidates) > MAX_CREATE_PER_RUN:
        must = [start for start in (period, last) if start in candidates]
        keep = {*candidates[: MAX_CREATE_PER_RUN - len(must)], *must}
        create = sorted(keep)
    deferred = len(candidates) - len(create)

    drop: list[str] = []
    if cutoff is not None:
        drop = sorted(
            child_name(table, start) for start in starts if next_start(table, start) <= cutoff
        )
    return Window(create=tuple(create), drop=tuple(drop), deferred=deferred)


def _create(table: str, start: date) -> Composed:
    spec = _table(table)
    if start != partition_start(table, start):
        raise ValueError(
            f"{spec.name}: {start.isoformat()} is not a {spec.interval.value} partition start"
        )
    return SQL("CREATE TABLE {} PARTITION OF {} FOR VALUES FROM ({}) TO ({})").format(
        Identifier(child_name(table, start)),
        Identifier(spec.name),
        Literal(start),
        Literal(next_start(table, start)),
    )


def create_partition_sql(table: str, start: date) -> str:
    """`CREATE TABLE ... PARTITION OF ...` with `date` bounds (D-P4-05).

    No `IF NOT EXISTS`. A retried run is idempotent because `plan_window` is planned
    against the children actually in `pg_inherits`, so a genuinely missing child is the
    only thing in the create list; the clause would therefore buy nothing except the
    silence it costs. A plain table already squatting on the child's name would no-op the
    statement, the run would report a child it never attached, and the first `INSERT` into
    that day would fail with "no partition of relation ... found for row". `42P07` inside
    the run's one transaction is the honest answer: the whole run rolls back and nothing
    is left half done.

    `as_string()` needs no connection: the statement carries no server-side placeholder,
    only an identifier and two date literals, both rendered here.
    """
    return _create(table, start).as_string()


def _parent_of(child: str) -> str:
    """The registered parent name of a *managed* child, or `ValueError`.

    Deliberately `_child_start` and not the fence: `detach`/`drop` compute nothing from the
    name, but they can only act on a child whose bounds this module can place. A child whose
    name matches the fence yet carries an impossible date is therefore never dropped, which
    keeps its rows forever rather than guessing a window for them.
    """
    for spec in PARTITIONED.values():
        if _child_start(spec, child) is not None:
            return spec.name
    raise ValueError(f"not a partition child of any registered table: {child!r}")


def _detach(child: str) -> Composed:
    return SQL("ALTER TABLE {} DETACH PARTITION {}").format(
        Identifier(_parent_of(child)), Identifier(child)
    )


def detach_sql(child: str) -> str:
    """Plain `DETACH` — `CONCURRENTLY` is declined, see the module docstring (D-P4-03)."""
    return _detach(child).as_string()


def _drop(child: str) -> Composed:
    _parent_of(child)
    return SQL("DROP TABLE IF EXISTS {}").format(Identifier(child))


def drop_sql(child: str) -> str:
    """`DROP TABLE` for a detached child. `IF EXISTS` keeps a retried run idempotent."""
    return _drop(child).as_string()


def _analyze(table: str) -> Composed:
    """`ANALYZE` one parent. Never run inside the DDL transaction (D-P4-03)."""
    return SQL("ANALYZE {}").format(Identifier(_table(table).name))


def _children(conn: psycopg.Connection[Any], table: str) -> list[str]:
    """Managed children of one parent: attached, and a name planning can place.

    A hand-attached child with a name the registry does not recognise is left out, so
    planning never tries to compute bounds for a name that encodes no real date.
    """
    rows = conn.execute(
        """
        SELECT child.relname
          FROM pg_inherits AS i
          JOIN pg_class AS child ON child.oid = i.inhrelid
          JOIN pg_class AS parent ON parent.oid = i.inhparent
         WHERE parent.oid = to_regclass(%s)
        """,
        (table,),
    ).fetchall()
    spec = _table(table)
    names: list[str] = []
    for row in rows:
        name = row[0]
        if isinstance(name, str) and _child_start(spec, name) is not None:
            names.append(name)
    return names


def _run(conn: psycopg.Connection[Any], statement: Composed) -> None:
    """Execute one statement built by `_create`/`_detach`/`_drop`/`_analyze`.

    One executed-statement chokepoint, so the lint note lives here instead of at four call
    sites: DDL cannot bind a parameter for an identifier, and the four builders above
    compose from the frozen registry with `Identifier` and `Literal` only. The
    `pi-lens-ignore` below records exactly that gap in the rule.
    """
    # pi-lens-ignore: python-sql-injection
    conn.execute(statement)


def partition_maintenance(conn: psycopg.Connection[Any], *, now: date) -> MaintenanceResult:
    """Create what is missing, drop what is past retention, re-analyze what changed.

    One transaction, guarded by `pg_try_advisory_xact_lock` first: a second concurrent
    runner returns `skipped=True` without touching anything. `SET LOCAL lock_timeout`
    bounds a contended DDL instead of letting it queue every later `INSERT` on the
    parent behind an `ACCESS EXCLUSIVE` request. `ANALYZE` runs after the transaction
    commits, one statement per touched parent, so no snapshot spans a full scan.

    Takes its own transaction and commits, and refuses a connection that is not idle
    (`TransactionStatus.IDLE`): the `ANALYZE` loop runs after the DDL transaction commits,
    and its own commit would otherwise publish whatever the caller still had open, so a
    caller who relied on `rollback()` would lose that. The window is validated first: a
    retention shorter than one partition fails with `ValueError` naming the table before any
    lock or DDL, and nothing is left half done.
    """
    for table in PARTITIONED:
        # Validate before the lock: a misconfigured window must fail without DDL.
        _validate_window(table)

    # Enforced, not merely documented: `conn.commit()` below is unavoidable because the
    # ANALYZE must not share the DDL transaction, so the precondition is what keeps it from
    # publishing a transaction this function does not own.
    if conn.info.transaction_status is not TransactionStatus.IDLE:
        raise ValueError(
            "partition_maintenance owns its transaction: call it with an idle connection "
            f"(transaction_status={conn.info.transaction_status.name})"
        )

    created: list[str] = []
    dropped: list[str] = []
    touched: list[str] = []
    deferred = 0
    with conn.transaction():
        lock = conn.execute(
            "SELECT pg_try_advisory_xact_lock(hashtext(%s))", (LOCK_KEY,)
        ).fetchone()
        if lock is None or not bool(lock[0]):
            return MaintenanceResult(created=(), dropped=(), analyzed=(), skipped=True)
        conn.execute("SET LOCAL lock_timeout = '3s'")
        for table in PARTITIONED:
            window = plan_window(table, now, _children(conn, table))
            deferred += window.deferred
            for start in window.create:
                _run(conn, _create(table, start))
                created.append(child_name(table, start))
            for child in window.drop:
                _run(conn, _detach(child))
                _run(conn, _drop(child))
                dropped.append(child)
            if window.create or window.drop:
                touched.append(table)

    analyzed: list[str] = []
    for table in touched:
        _run(conn, _analyze(table))
        analyzed.append(table)
    conn.commit()
    return MaintenanceResult(
        created=tuple(created),
        dropped=tuple(dropped),
        analyzed=tuple(analyzed),
        skipped=False,
        deferred=deferred,
    )


def main(argv: list[str] | None = None) -> int:
    """`python -m pme.store.partitions [--now YYYY-MM-DD]`, the deploy step (Phase 18)."""
    parser = argparse.ArgumentParser(
        prog="python -m pme.store.partitions",
        description="Create the next partition of every partitioned table, drop past retention.",
    )
    parser.add_argument("--now", type=date.fromisoformat, default=None, help="YYYY-MM-DD")
    args = parser.parse_args(argv)
    now = args.now if isinstance(args.now, date) else datetime.now(UTC).date()

    from pme.platform.settings import settings

    with psycopg.connect(settings.postgres_dsn) as conn:
        result = partition_maintenance(conn, now=now)
    print(
        f"skipped={result.skipped} created={len(result.created)} "
        f"dropped={len(result.dropped)} analyzed={len(result.analyzed)} "
        f"deferred={result.deferred}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
