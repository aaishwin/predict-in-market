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

LOCK_KEY = "pme.partition_maintenance"

MONTH_MAX_DAYS = 31

MAX_CREATE_PER_RUN = 24

RETENTION_SETTING: Mapping[str, str] = {
    "book_snapshot_index": "RETENTION_DAYS_BOOK_INDEX",
    "trade": "RETENTION_DAYS_TRADE",
}


class Interval(StrEnum):
    MONTHLY = "monthly"
    DAILY = "daily"


@dataclass(frozen=True, slots=True)
class PartitionedTable:
    name: str
    interval: Interval
    retention_days: Callable[[], int | None]


def _retention_book_index() -> int | None:
    from pme.platform.settings import settings

    return settings.retention_days_book_index


def _retention_trade() -> int | None:
    from pme.platform.settings import settings

    return settings.retention_days_trade


def _retention_none() -> int | None:
    return None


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
    create: tuple[date, ...]
    drop: tuple[str, ...]
    deferred: int = 0


@dataclass(frozen=True, slots=True)
class MaintenanceResult:
    created: tuple[str, ...]
    dropped: tuple[str, ...]
    analyzed: tuple[str, ...]
    skipped: bool
    deferred: int = 0


def _table(table: str) -> PartitionedTable:
    try:
        return PARTITIONED[table]
    except KeyError:
        raise KeyError(f"unknown partitioned table: {table!r}") from None


@functools.cache
def _child_pattern(name: str, interval: Interval) -> re.Pattern[str]:
    stem = re.escape(name)
    if interval is Interval.MONTHLY:
        return re.compile(rf"{stem}_(\d{{4}})_(\d{{2}})")
    return re.compile(rf"{stem}_(\d{{4}})_(\d{{2}})_(\d{{2}})")


def _child_shape(spec: PartitionedTable, name: str) -> bool:
    return _child_pattern(spec.name, spec.interval).fullmatch(name) is not None


def _child_start(spec: PartitionedTable, name: str) -> date | None:
    match = _child_pattern(spec.name, spec.interval).fullmatch(name)
    if match is None:
        return None
    year, month = int(match[1]), int(match[2])
    day = int(match[3]) if spec.interval is Interval.DAILY else 1
    try:
        return date(year, month, day)
    except ValueError:
        return None


def partition_start(table: str, when: date) -> date:
    spec = _table(table)
    if spec.interval is Interval.MONTHLY:
        return when.replace(day=1)
    return when


def next_start(table: str, start: date) -> date:
    spec = _table(table)
    if spec.interval is Interval.MONTHLY:
        return date(start.year + start.month // 12, start.month % 12 + 1, 1)
    return start + timedelta(days=1)


def child_name(table: str, start: date) -> str:
    spec = _table(table)
    if spec.interval is Interval.MONTHLY:
        return f"{spec.name}_{start.year:04d}_{start.month:02d}"
    return f"{spec.name}_{start.year:04d}_{start.month:02d}_{start.day:02d}"


def is_child_name(table: str, name: str) -> bool:
    return _child_shape(_table(table), name)


def is_partition_child(name: str) -> bool:
    return any(_child_shape(spec, name) for spec in PARTITIONED.values())


def _validate_window(table: str) -> PartitionedTable:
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
    spec = _validate_window(table)
    starts = set()
    for name in existing:
        start = _child_start(spec, name)
        if start is not None:
            starts.add(start)

    retention = spec.retention_days()
    cutoff = None if retention is None else now - timedelta(days=retention)

    period = partition_start(table, now)
    baseline = min(starts | {period})
    last = next_start(table, period)

    lower = baseline if cutoff is None else max(baseline, partition_start(table, cutoff))
    if lower > last:
        candidates_total = 0
    else:
        if spec.interval is Interval.MONTHLY:
            span = (last.year - lower.year) * 12 + (last.month - lower.month) + 1
        else:
            span = (last - lower).days + 1
        candidates_total = span - sum(1 for start in starts if lower <= start <= last)

    must = [start for start in (period, last) if lower <= start <= last and start not in starts]
    target = (
        MAX_CREATE_PER_RUN - len(must)
        if candidates_total > MAX_CREATE_PER_RUN
        else candidates_total
    )
    candidates: list[date] = []
    cursor = lower
    while cursor <= last and len(candidates) < target:
        if cursor not in starts:
            candidates.append(cursor)
        cursor = next_start(table, cursor)
    create = sorted({*candidates, *must})
    deferred = candidates_total - len(create)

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
    return _create(table, start).as_string()


def _parent_of(child: str) -> str:
    for spec in PARTITIONED.values():
        if _child_start(spec, child) is not None:
            return spec.name
    raise ValueError(f"not a partition child of any registered table: {child!r}")


def _detach(child: str) -> Composed:
    return SQL("ALTER TABLE {} DETACH PARTITION {}").format(
        Identifier(_parent_of(child)), Identifier(child)
    )


def detach_sql(child: str) -> str:
    return _detach(child).as_string()


def _drop(child: str) -> Composed:
    _parent_of(child)
    return SQL("DROP TABLE IF EXISTS {}").format(Identifier(child))


def drop_sql(child: str) -> str:
    return _drop(child).as_string()


def _analyze(table: str) -> Composed:
    return SQL("ANALYZE {}").format(Identifier(_table(table).name))


def _children(conn: psycopg.Connection[Any], table: str) -> list[str]:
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
    # pi-lens-ignore: python-sql-injection
    conn.execute(statement)


def partition_maintenance(conn: psycopg.Connection[Any], *, now: date) -> MaintenanceResult:
    for table in PARTITIONED:
        _validate_window(table)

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
