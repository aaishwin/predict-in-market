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
from sortedcontainers import SortedSet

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


def retention_none() -> int | None:
    return None


def retention_from_setting(setting: str) -> Callable[[], int | None]:
    def read() -> int | None:
        from pme.platform.settings import settings

        value: int | None = getattr(settings, setting)
        return value

    return read


PARTITIONED: Mapping[str, PartitionedTable] = {
    "raw_segment": PartitionedTable("raw_segment", Interval.MONTHLY, retention_none),
    "book_snapshot_index": PartitionedTable(
        "book_snapshot_index", Interval.DAILY, retention_from_setting("retention_days_book_index")
    ),
    "trade": PartitionedTable(
        "trade", Interval.DAILY, retention_from_setting("retention_days_trade")
    ),
    "resolution": PartitionedTable("resolution", Interval.MONTHLY, retention_none),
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


def table_spec(table: str) -> PartitionedTable:
    try:
        return PARTITIONED[table]
    except KeyError:
        raise KeyError(f"unknown partitioned table: {table!r}") from None


@functools.cache
def child_pattern(name: str, interval: Interval) -> re.Pattern[str]:
    stem = re.escape(name)
    day = "" if interval is Interval.MONTHLY else r"_(\d{2})"
    return re.compile(rf"{stem}_(\d{{4}})_(\d{{2}}){day}")


def child_shape(spec: PartitionedTable, name: str) -> bool:
    return child_pattern(spec.name, spec.interval).fullmatch(name) is not None


def child_start(spec: PartitionedTable, name: str) -> date | None:
    match = child_pattern(spec.name, spec.interval).fullmatch(name)
    if match is None:
        return None
    day = int(match[3]) if spec.interval is Interval.DAILY else 1
    try:
        return date(int(match[1]), int(match[2]), day)
    except ValueError:
        return None


def partition_start(table: str, when: date) -> date:
    return when.replace(day=1) if table_spec(table).interval is Interval.MONTHLY else when


def next_start(table: str, start: date) -> date:
    if table_spec(table).interval is Interval.MONTHLY:
        return date(start.year + start.month // 12, start.month % 12 + 1, 1)
    return start + timedelta(days=1)


def child_name(table: str, start: date) -> str:
    spec = table_spec(table)
    day = f"_{start.day:02d}" if spec.interval is Interval.DAILY else ""
    return f"{spec.name}_{start.year:04d}_{start.month:02d}{day}"


def is_child_name(table: str, name: str) -> bool:
    return child_shape(table_spec(table), name)


def is_partition_child(name: str) -> bool:
    return any(child_shape(spec, name) for spec in PARTITIONED.values())


def validate_window(table: str) -> PartitionedTable:
    spec = table_spec(table)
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
    spec = validate_window(table)
    starts = SortedSet(start for name in existing if (start := child_start(spec, name)) is not None)
    retention = spec.retention_days()
    cutoff = None if retention is None else now - timedelta(days=retention)
    period = partition_start(table, now)
    baseline = min(starts | {period})
    last = next_start(table, period)
    lower = baseline if cutoff is None else max(baseline, partition_start(table, cutoff))
    if spec.interval is Interval.MONTHLY:
        span = (last.year - lower.year) * 12 + (last.month - lower.month) + 1
    else:
        span = (last - lower).days + 1
    candidates_total = max(span, 0) - sum(1 for start in starts if lower <= start <= last)
    must = [start for start in (period, last) if lower <= start <= last and start not in starts]
    target = MAX_CREATE_PER_RUN - len(must)
    if candidates_total <= MAX_CREATE_PER_RUN:
        target = candidates_total
    candidates: list[date] = []
    cursor = lower
    while cursor <= last and len(candidates) < target:
        if cursor not in starts:
            candidates.append(cursor)
        cursor = next_start(table, cursor)
    created_starts = sorted({*candidates, *must})
    deferred = candidates_total - len(created_starts)
    dropped: tuple[str, ...] = ()
    if cutoff is not None:
        dropped = tuple(
            child_name(table, start) for start in starts if next_start(table, start) <= cutoff
        )
    return Window(create=tuple(created_starts), drop=dropped, deferred=deferred)


def create(table: str, start: date) -> Composed:
    spec = table_spec(table)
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
    return create(table, start).as_string()


def parent_of(child: str) -> str:
    for spec in PARTITIONED.values():
        if child_start(spec, child) is not None:
            return spec.name
    raise ValueError(f"not a partition child of any registered table: {child!r}")


def detach(child: str) -> Composed:
    return SQL("ALTER TABLE {} DETACH PARTITION {}").format(
        Identifier(parent_of(child)), Identifier(child)
    )


def detach_sql(child: str) -> str:
    return detach(child).as_string()


def drop(child: str) -> Composed:
    parent_of(child)
    return SQL("DROP TABLE IF EXISTS {}").format(Identifier(child))


def drop_sql(child: str) -> str:
    return drop(child).as_string()


def analyze(table: str) -> Composed:
    return SQL("ANALYZE {}").format(Identifier(table_spec(table).name))


def children(conn: psycopg.Connection[Any], table: str) -> list[str]:
    rows = conn.execute(
        "SELECT child.relname FROM pg_inherits AS i "
        "JOIN pg_class AS child ON child.oid = i.inhrelid "
        "JOIN pg_class AS parent ON parent.oid = i.inhparent "
        "WHERE parent.oid = to_regclass(%s)",
        (table,),
    ).fetchall()
    spec = table_spec(table)
    names = [row[0] for row in rows]
    return [name for name in names if isinstance(name, str) and child_start(spec, name) is not None]


def run(conn: psycopg.Connection[Any], statement: Composed) -> None:
    # pi-lens-ignore: python-sql-injection
    conn.execute(statement)


def partition_maintenance(conn: psycopg.Connection[Any], *, now: date) -> MaintenanceResult:
    for table in PARTITIONED:
        validate_window(table)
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
            window = plan_window(table, now, children(conn, table))
            deferred += window.deferred
            for start in window.create:
                run(conn, create(table, start))
                created.append(child_name(table, start))
            for child in window.drop:
                run(conn, detach(child))
                run(conn, drop(child))
                dropped.append(child)
            if window.create or window.drop:
                touched.append(table)
    for table in touched:
        run(conn, analyze(table))
    analyzed = list(touched)
    conn.commit()
    return MaintenanceResult(tuple(created), tuple(dropped), tuple(analyzed), False, deferred)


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
        f"dropped={len(result.dropped)} analyzed={len(result.analyzed)} deferred={result.deferred}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
