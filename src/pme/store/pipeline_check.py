from collections.abc import Mapping
from typing import Any, Final, LiteralString

import psycopg
from psycopg.rows import dict_row

from pme.contracts.enums import PipelineMode

TABLE: Final = "pipeline_check"
BASELINE_SUFFIX: Final = ".baseline"
COMPLETENESS_SCALE: Final = 1_000_000
COLUMNS: Final[LiteralString] = (
    "check_name, partition_key, status, mode, last_success_ms, lag_ms, items_seen, "
    "items_expected, completeness_micros, degraded_reason, observed_at_ms, created_at"
)

_SELECT_LATEST: Final[LiteralString] = (
    f"SELECT {COLUMNS} FROM pipeline_check WHERE check_name = %(name)s "
    "AND partition_key = %(partition_key)s "
    "ORDER BY observed_at_ms DESC, created_at DESC LIMIT 1"
)

_INSERT_RUN: Final = (
    "INSERT INTO pipeline_check (check_name, partition_key, status, mode, last_success_ms, "
    "lag_ms, items_seen, items_expected, completeness_micros, degraded_reason, observed_at_ms) "
    "VALUES (%(check_name)s, %(partition_key)s, %(status)s, %(mode)s, %(last_success_ms)s, "
    "%(lag_ms)s, %(items_seen)s, %(items_expected)s, %(completeness_micros)s, "
    "%(degraded_reason)s, %(observed_at_ms)s) "
    "ON CONFLICT (check_name, partition_key, observed_at_ms) DO NOTHING RETURNING 1"
)

_INSERT_BASELINE: Final = (
    "INSERT INTO pipeline_check (check_name, partition_key, status, mode, last_success_ms, "
    "items_seen, items_expected, completeness_micros, degraded_reason, observed_at_ms) "
    "VALUES (%(check_name)s, %(partition_key)s, %(status)s, %(mode)s, %(last_success_ms)s, "
    "NULL, %(items_expected)s, NULL, NULL, %(observed_at_ms)s) "
    "ON CONFLICT (check_name, partition_key, observed_at_ms) DO NOTHING RETURNING 1"
)


def query(
    conn: psycopg.Connection[Any], statement: LiteralString, params: Mapping[str, object]
) -> list[dict[str, Any]]:
    # pi-lens-ignore: python-sql-injection
    return conn.cursor(row_factory=dict_row).execute(statement, params).fetchall()


def checked_name(check_name: str) -> str:
    if not check_name or check_name.endswith(BASELINE_SUFFIX):
        raise ValueError(
            f"check_name must be a non-empty run check name without the {BASELINE_SUFFIX!r} suffix"
        )
    return check_name


def require_non_negative(**values: int | None) -> None:
    for field, value in values.items():
        if value is not None and value < 0:
            raise ValueError(f"{field} must be >= 0, got {value}")


def baseline_name(check_name: str) -> str:
    return f"{check_name}{BASELINE_SUFFIX}"


def completeness_micros(items_seen: int, items_expected: int | None) -> int | None:
    if items_seen < 0:
        raise ValueError(f"items_seen must be >= 0, got {items_seen}")
    if items_expected is None or items_expected <= 0:
        return None
    return min(COMPLETENESS_SCALE, items_seen * COMPLETENESS_SCALE // items_expected)


def latest_baseline(
    conn: psycopg.Connection[Any], *, check_name: str, partition_key: str
) -> dict[str, Any] | None:
    rows = query(
        conn,
        _SELECT_LATEST,
        {
            "name": baseline_name(checked_name(check_name)),
            "partition_key": partition_key,
        },
    )
    return rows[0] if rows else None


def latest_run(
    conn: psycopg.Connection[Any], *, check_name: str, partition_key: str
) -> dict[str, Any] | None:
    rows = query(
        conn,
        _SELECT_LATEST,
        {"name": checked_name(check_name), "partition_key": partition_key},
    )
    return rows[0] if rows else None


def append_run(
    conn: psycopg.Connection[Any],
    *,
    check_name: str,
    partition_key: str,
    observed_at_ms: int,
    status: str,
    items_seen: int,
    mode: PipelineMode = PipelineMode.LIVE,
    last_success_ms: int | None = None,
    lag_ms: int | None = None,
    degraded_reason: str | None = None,
) -> bool:
    checked_name(check_name)
    require_non_negative(
        observed_at_ms=observed_at_ms,
        last_success_ms=last_success_ms,
        lag_ms=lag_ms,
    )
    baseline = latest_baseline(conn, check_name=check_name, partition_key=partition_key)
    expected = baseline["items_expected"] if baseline is not None else None
    items_expected = int(expected) if expected is not None else None
    params: dict[str, object] = {
        "check_name": check_name,
        "partition_key": partition_key,
        "status": status,
        "mode": PipelineMode(mode).value,
        "last_success_ms": last_success_ms,
        "lag_ms": lag_ms,
        "items_seen": items_seen,
        "items_expected": items_expected,
        "completeness_micros": completeness_micros(items_seen, items_expected),
        "degraded_reason": degraded_reason,
        "observed_at_ms": observed_at_ms,
    }
    return bool(query(conn, _INSERT_RUN, params))


def record_baseline(
    conn: psycopg.Connection[Any],
    *,
    check_name: str,
    partition_key: str,
    observed_at_ms: int,
    items_expected: int,
    mode: PipelineMode = PipelineMode.LIVE,
    status: str = "OK",
    last_success_ms: int | None = None,
) -> bool:
    checked_name(check_name)
    require_non_negative(
        observed_at_ms=observed_at_ms,
        items_expected=items_expected,
        last_success_ms=last_success_ms,
    )
    params: dict[str, object] = {
        "check_name": baseline_name(check_name),
        "partition_key": partition_key,
        "status": status,
        "mode": PipelineMode(mode).value,
        "last_success_ms": last_success_ms,
        "items_expected": items_expected,
        "observed_at_ms": observed_at_ms,
    }
    return bool(query(conn, _INSERT_BASELINE, params))
