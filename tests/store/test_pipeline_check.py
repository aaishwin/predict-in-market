import uuid
from collections.abc import Iterator
from typing import Any

import psycopg
import pytest

from pme.contracts.enums import PipelineMode
from pme.store.pipeline_check import (
    BASELINE_SUFFIX,
    append_run,
    baseline_name,
    latest_baseline,
    latest_run,
    record_baseline,
)

pytestmark = [pytest.mark.integration, pytest.mark.postgres]

PARTITION = "kalshi:/markets"


@pytest.fixture
def check(scratch_db: Any) -> Iterator[str]:
    name = f"test_phase8_pipeline_check_{uuid.uuid4().hex[:12]}"
    try:
        yield name
    finally:
        with scratch_db.connection() as conn:
            conn.execute(
                "DELETE FROM pipeline_check WHERE check_name IN (%s, %s)",
                (name, baseline_name(name)),
            )


def run(
    check_name: str,
    *,
    observed_at_ms: int,
    items_seen: int,
    partition_key: str = PARTITION,
) -> dict[str, Any]:
    return {
        "check_name": check_name,
        "partition_key": partition_key,
        "observed_at_ms": observed_at_ms,
        "status": "OK",
        "items_seen": items_seen,
    }


def baseline(
    check_name: str,
    *,
    observed_at_ms: int,
    items_expected: int,
    partition_key: str = PARTITION,
) -> dict[str, Any]:
    return {
        "check_name": check_name,
        "partition_key": partition_key,
        "observed_at_ms": observed_at_ms,
        "items_expected": items_expected,
    }


def count_rows(conn: psycopg.Connection[Any], check_name: str) -> int:
    row = conn.execute(
        "SELECT count(*) FROM pipeline_check WHERE check_name = %s", (check_name,)
    ).fetchone()
    assert row is not None
    return int(row[0])


def test_baseline_name_appends_the_suffix() -> None:
    assert BASELINE_SUFFIX == ".baseline"
    assert baseline_name("kalshi.rest_markets") == "kalshi.rest_markets.baseline"


def test_runs_at_two_observed_at_ms_both_persist_and_latest_run_is_the_newer(
    scratch_db: Any, check: str
) -> None:
    with scratch_db.connection() as conn:
        assert append_run(conn, **run(check, observed_at_ms=2_000, items_seen=7)) is True
        assert append_run(conn, **run(check, observed_at_ms=1_000, items_seen=5)) is True

        assert count_rows(conn, check) == 2
        newer = latest_run(conn, check_name=check, partition_key=PARTITION)
        assert newer is not None
        assert newer["observed_at_ms"] == 2_000
        assert newer["items_seen"] == 7
        assert newer["check_name"] == check
        assert newer["mode"] == "LIVE"


def test_append_run_stores_the_requested_mode_and_degraded_reason(
    scratch_db: Any, check: str
) -> None:
    with scratch_db.connection() as conn:
        inserted = append_run(
            conn,
            mode=PipelineMode.REPLAY,
            degraded_reason="duplicate_page_ids",
            **run(check, observed_at_ms=1_000, items_seen=1),
        )
        assert inserted is True
        stored = latest_run(conn, check_name=check, partition_key=PARTITION)
        assert stored is not None
        assert stored["mode"] == "REPLAY"
        assert stored["degraded_reason"] == "duplicate_page_ids"


def test_latest_baseline_returns_the_newest_baseline_and_ignores_run_rows(
    scratch_db: Any, check: str
) -> None:
    with scratch_db.connection() as conn:
        assert latest_baseline(conn, check_name=check, partition_key=PARTITION) is None
        assert append_run(conn, **run(check, observed_at_ms=500, items_seen=1)) is True
        assert latest_baseline(conn, check_name=check, partition_key=PARTITION) is None

        assert record_baseline(conn, **baseline(check, observed_at_ms=1_000, items_expected=100))
        assert record_baseline(conn, **baseline(check, observed_at_ms=2_000, items_expected=200))
        assert append_run(conn, **run(check, observed_at_ms=3_000, items_seen=50)) is True

        found = latest_baseline(conn, check_name=check, partition_key=PARTITION)
        assert found is not None
        assert found["observed_at_ms"] == 2_000
        assert found["items_expected"] == 200
        assert found["check_name"] == baseline_name(check)

        # A baseline newer than every run does not become the latest run.
        assert record_baseline(conn, **baseline(check, observed_at_ms=4_000, items_expected=300))
        newest_run = latest_run(conn, check_name=check, partition_key=PARTITION)
        assert newest_run is not None
        assert newest_run["observed_at_ms"] == 3_000
        assert newest_run["check_name"] == check


def test_completeness_is_null_without_baseline_numeric_and_capped(
    scratch_db: Any, check: str
) -> None:
    with scratch_db.connection() as conn:
        assert append_run(conn, **run(check, observed_at_ms=1_000, items_seen=50)) is True
        unbounded = latest_run(conn, check_name=check, partition_key=PARTITION)
        assert unbounded is not None
        assert unbounded["items_expected"] is None
        assert unbounded["completeness_micros"] is None

        assert record_baseline(conn, **baseline(check, observed_at_ms=2_000, items_expected=200))
        assert append_run(conn, **run(check, observed_at_ms=3_000, items_seen=50)) is True
        partial = latest_run(conn, check_name=check, partition_key=PARTITION)
        assert partial is not None
        assert partial["items_expected"] == 200
        assert partial["completeness_micros"] == 250_000

        assert append_run(conn, **run(check, observed_at_ms=4_000, items_seen=500)) is True
        capped = latest_run(conn, check_name=check, partition_key=PARTITION)
        assert capped is not None
        assert capped["completeness_micros"] == 1_000_000


def test_a_zero_or_absent_baseline_keeps_completeness_null(scratch_db: Any, check: str) -> None:
    with scratch_db.connection() as conn:
        assert record_baseline(conn, **baseline(check, observed_at_ms=1_000, items_expected=0))
        assert append_run(conn, **run(check, observed_at_ms=2_000, items_seen=5)) is True
        stored = latest_run(conn, check_name=check, partition_key=PARTITION)
        assert stored is not None
        assert stored["items_expected"] == 0
        assert stored["completeness_micros"] is None


def test_record_baseline_writes_null_items_seen_and_completeness(
    scratch_db: Any, check: str
) -> None:
    with scratch_db.connection() as conn:
        inserted = record_baseline(conn, **baseline(check, observed_at_ms=1_000, items_expected=42))
        assert inserted is True

        stored = latest_baseline(conn, check_name=check, partition_key=PARTITION)
        assert stored is not None
        assert stored["check_name"] == baseline_name(check)
        assert stored["partition_key"] == PARTITION
        assert stored["status"] == "OK"
        assert stored["mode"] == "LIVE"
        assert stored["items_seen"] is None
        assert stored["items_expected"] == 42
        assert stored["completeness_micros"] is None
        assert stored["degraded_reason"] is None
        assert stored["observed_at_ms"] == 1_000
        assert stored["created_at"] is not None


def test_appending_the_same_key_twice_inserts_once_and_keeps_the_first_values(
    scratch_db: Any, check: str
) -> None:
    with scratch_db.connection() as conn:
        assert append_run(conn, **run(check, observed_at_ms=1_000, items_seen=5)) is True
        assert append_run(conn, **run(check, observed_at_ms=1_000, items_seen=99)) is False

        assert count_rows(conn, check) == 1
        stored = latest_run(conn, check_name=check, partition_key=PARTITION)
        assert stored is not None
        assert stored["items_seen"] == 5

        assert record_baseline(conn, **baseline(check, observed_at_ms=1_000, items_expected=10))
        assert not record_baseline(conn, **baseline(check, observed_at_ms=1_000, items_expected=20))
        assert count_rows(conn, baseline_name(check)) == 1


def test_invalid_inputs_are_refused_before_writing(scratch_db: Any, check: str) -> None:
    with scratch_db.connection() as conn:
        with pytest.raises(ValueError):
            append_run(conn, **run(check, observed_at_ms=1_000, items_seen=-1))
        with pytest.raises(ValueError):
            record_baseline(conn, **baseline(check, observed_at_ms=1_000, items_expected=-1))
        with pytest.raises(ValueError):
            append_run(conn, **run("", observed_at_ms=1_000, items_seen=1))
        with pytest.raises(ValueError):
            append_run(conn, **run(baseline_name(check), observed_at_ms=1_000, items_seen=1))
        assert count_rows(conn, check) == 0
        assert count_rows(conn, baseline_name(check)) == 0
