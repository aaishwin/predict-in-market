from datetime import date
from typing import Any

import pytest

from pme.store.partitions import (
    MAX_CREATE_PER_RUN,
    PARTITIONED,
    Interval,
    MaintenanceResult,
    PartitionedTable,
    Window,
    child_name,
    partition_maintenance,
    partition_start,
    plan_window,
)

TODAY = date(2026, 3, 3)
TOMORROW = date(2026, 3, 4)
NEXT_MONTH = date(2026, 4, 1)

TRADE_RETENTION = 365
BOOK_RETENTION = 90


@pytest.fixture
def retention_of(monkeypatch: pytest.MonkeyPatch) -> Any:

    def replace(table: str, interval: Interval, retention: int | None) -> None:
        monkeypatch.setitem(
            PARTITIONED, table, PartitionedTable(table, interval, lambda: retention)
        )

    return replace


@pytest.fixture(autouse=True)
def pinned_registry(retention_of: Any) -> None:
    retention_of("trade", Interval.DAILY, TRADE_RETENTION)
    retention_of("book_snapshot_index", Interval.DAILY, BOOK_RETENTION)
    retention_of("raw_segment", Interval.MONTHLY, None)
    retention_of("resolution", Interval.MONTHLY, None)


def start_of(table: str, name: str) -> date:
    parts = name[len(table) + 1 :].split("_")
    year, month = int(parts[0]), int(parts[1])
    day = int(parts[2]) if PARTITIONED[table].interval is Interval.DAILY else 1
    return date(year, month, day)


def assert_window_invariants(table: str, existing: list[str], window: Window) -> None:
    today = partition_start(table, TODAY)
    attached = {start_of(table, name) for name in existing}
    assert len(window.create) <= MAX_CREATE_PER_RUN, window.create
    assert window.create == tuple(sorted(window.create)), "create must stay sorted"
    assert window.deferred >= 0
    assert today in window.create or today in attached, (
        f"{table}: today {today} is neither created nor attached; the next INSERT fails"
    )


def test_the_cap_is_24() -> None:
    assert MAX_CREATE_PER_RUN == 24


def test_a_typo_year_in_a_monthly_child_name_is_capped_and_deferred() -> None:
    existing = ["raw_segment_0026_03"]

    window = plan_window("raw_segment", TODAY, existing)

    assert len(window.create) == MAX_CREATE_PER_RUN
    assert window.create == tuple(sorted(window.create))
    assert window.create[:22] == tuple(
        date(26 + (3 + n) // 12, (3 + n) % 12 + 1, 1) for n in range(22)
    )
    assert partition_start("raw_segment", TODAY) in window.create
    assert NEXT_MONTH in window.create
    assert window.deferred == 24_001 - MAX_CREATE_PER_RUN
    assert window.deferred == 23_977


def test_the_capped_window_keeps_todays_partition_and_never_duplicates_the_reinsertion() -> None:
    window = plan_window("raw_segment", TODAY, ["raw_segment_0026_03"])

    assert partition_start("raw_segment", TODAY) in window.create
    assert window.create[-1] == NEXT_MONTH, "the next partition must survive the re-sort too"
    assert window.create[-2] == date(2026, 3, 1), "today is beside it, not instead of it"
    assert window.create[0] == date(26, 4, 1), "the oldest gap month must still be created"
    assert len(set(window.create)) == len(window.create)
    assert window.create.count(partition_start("raw_segment", TODAY)) == 1


def test_period_already_a_monthly_child_is_never_proposed_for_creation() -> None:
    existing = ["raw_segment_0026_03", "raw_segment_2026_03"]

    window = plan_window("raw_segment", TODAY, existing)

    assert partition_start("raw_segment", TODAY) not in window.create
    assert child_name("raw_segment", TODAY) not in {
        child_name("raw_segment", start) for start in window.create
    }
    assert len(window.create) == MAX_CREATE_PER_RUN
    assert window.deferred == 24_001 - 1 - MAX_CREATE_PER_RUN


def test_period_already_a_daily_child_is_never_proposed_for_creation() -> None:
    existing = ["trade_0026_03_02", "trade_2026_03_03"]

    window = plan_window("trade", TODAY, existing)

    assert partition_start("trade", TODAY) not in window.create
    assert len(window.create) == MAX_CREATE_PER_RUN
    assert window.deferred == 366 - MAX_CREATE_PER_RUN
    assert window.create[0] == date(2025, 3, 3)


def test_every_created_child_is_absent_from_the_existing_set() -> None:
    existing = [
        "trade_0026_03_02",
        "trade_2026_03_03",
        "trade_2026_01_01",
        "trade_2026_02_15",
    ]

    window = plan_window("trade", TODAY, existing)

    created = {child_name("trade", start) for start in window.create}
    assert created & set(existing) == set()
    assert window.deferred == (367 - 3) - MAX_CREATE_PER_RUN


@pytest.mark.parametrize(
    ("oldest", "expected_created", "expected_deferred"),
    [
        (date(2026, 2, 8), 24, 0),
        (date(2026, 2, 7), 24, 1),
        (date(2026, 2, 1), 24, 7),
    ],
)
def test_the_cap_bites_at_exactly_25_candidates(
    oldest: date, expected_created: int, expected_deferred: int
) -> None:
    existing = [child_name("trade", oldest)]

    window = plan_window("trade", TODAY, existing)

    assert len(window.create) == expected_created
    assert window.deferred == expected_deferred
    assert window.deferred == (TOMORROW - oldest).days - expected_created
    assert partition_start("trade", TODAY) in window.create


def test_just_over_the_cap_keeps_todays_partition_and_the_next_one() -> None:
    window = plan_window("trade", TODAY, [child_name("trade", date(2026, 2, 7))])

    assert window.create[0] == date(2026, 2, 8), "the oldest gap day must still be created"
    assert partition_start("trade", TODAY) in window.create
    assert TOMORROW in window.create, "the next partition is mandatory, not deferred"
    assert len(window.create) == MAX_CREATE_PER_RUN
    assert window.deferred == 1, "25 candidates against a cap of 24 defers exactly one"


def test_a_two_year_monthly_gap_is_capped_at_24_one_month_partitions() -> None:
    window = plan_window("raw_segment", TODAY, ["raw_segment_2024_03"])

    assert len(window.create) == MAX_CREATE_PER_RUN
    assert window.create[0] == date(2024, 4, 1)
    assert window.create[-1] == NEXT_MONTH
    assert partition_start("raw_segment", TODAY) in window.create
    assert window.deferred == 1


def test_a_monthly_table_under_retention_drops_the_typo_child_and_keeps_today(
    retention_of: Any,
) -> None:
    retention_of("raw_segment", Interval.MONTHLY, 31)

    window = plan_window("raw_segment", TODAY, ["raw_segment_0026_03"])

    assert window.drop == ("raw_segment_0026_03",)
    assert partition_start("raw_segment", TODAY) in window.create
    assert len(window.create) <= MAX_CREATE_PER_RUN


def test_replaying_a_capped_run_never_re_creates_and_shrinks_deferred() -> None:
    existing = ["raw_segment_0026_03"]
    deferred: list[int] = []

    for _ in range(5):
        window = plan_window("raw_segment", TODAY, existing)
        created = [child_name("raw_segment", start) for start in window.create]
        assert set(created) & set(existing) == set(), f"re-created an attached child: {created}"
        existing = [*existing, *created]
        deferred.append(window.deferred)

    assert deferred == [23_977, 23_953, 23_929, 23_905, 23_881]
    assert deferred == sorted(deferred, reverse=True)


def test_a_converged_window_creates_only_today_and_tomorrow() -> None:
    window = plan_window("trade", TODAY, ["trade_2026_03_02"])

    assert window.create == (date(2026, 3, 3), date(2026, 3, 4))
    assert window.deferred == 0


@pytest.mark.parametrize("table", ["raw_segment", "trade"])
@pytest.mark.parametrize("case", ["none", "three-months", "two-years", "typo-year", "today-exists"])
def test_invariant_sweep(table: str, case: str) -> None:
    existing: list[str] = []
    if case == "three-months":
        existing = [child_name(table, date(2025, 12, 1))]
    elif case == "two-years":
        existing = [child_name(table, date(2024, 3, 1))]
    elif case == "typo-year":
        existing = [child_name(table, date(26, 3, 2 if table == "trade" else 1))]
    elif case == "today-exists":
        existing = [child_name(table, partition_start(table, TODAY))]

    window = plan_window(table, TODAY, existing)

    assert_window_invariants(table, existing, window)


@pytest.mark.parametrize("table", ["raw_segment", "trade"])
def test_deferred_plus_created_equals_the_candidate_count(table: str) -> None:
    typo = child_name(table, date(26, 3, 2 if table == "trade" else 1))

    window = plan_window(table, TODAY, [typo])

    if table == "raw_segment":
        candidates = (2026 - 26) * 12 + (4 - 3) + 1 - 1
    else:
        candidates = (TOMORROW - date(2025, 3, 3)).days + 1
    assert len(window.create) + window.deferred == candidates


def test_the_cap_does_not_swallow_a_short_retention_window(retention_of: Any) -> None:
    retention_of("trade", Interval.DAILY, 0)

    with pytest.raises(ValueError, match="RETENTION_DAYS_TRADE"):
        plan_window("trade", TODAY, ["trade_0026_03_02"])


def test_a_monthly_interval_under_31_days_still_raises_before_planning(
    retention_of: Any,
) -> None:
    retention_of("raw_segment", Interval.MONTHLY, 30)

    with pytest.raises(ValueError, match="raw_segment"):
        plan_window("raw_segment", TODAY, ["raw_segment_0026_03"])


def test_maintenance_rejects_a_short_window_before_any_planning(retention_of: Any) -> None:
    retention_of("trade", Interval.DAILY, 0)

    class Exploding:
        info = None

        def transaction(self) -> Any:  # pragma: no cover - must never be reached
            raise AssertionError("the window check must run before the transaction")

    with pytest.raises(ValueError, match="RETENTION_DAYS_TRADE"):
        partition_maintenance(Exploding(), now=TODAY)  # type: ignore[arg-type]


def test_window_deferred_defaults_to_zero_and_stays_equal() -> None:
    old = Window(create=(TODAY,), drop=("trade_2026_01_01",))

    assert old.deferred == 0
    assert old == Window(create=(TODAY,), drop=("trade_2026_01_01",), deferred=0)


def test_maintenance_result_deferred_defaults_to_zero_and_stays_equal() -> None:
    plain = MaintenanceResult(created=(), dropped=(), analyzed=(), skipped=True)

    assert plain.deferred == 0
    assert plain == MaintenanceResult(created=(), dropped=(), analyzed=(), skipped=True, deferred=0)


def test_main_prints_the_deferred_count(monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    import sys
    import types

    import psycopg

    import pme.store.partitions as module

    class FakeConnection:
        def __enter__(self) -> Any:
            return self

        def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
            return None

    stub = types.ModuleType("pme.platform.settings")
    stub.settings = types.SimpleNamespace(  # type: ignore[attr-defined]
        postgres_dsn="postgresql://stub/stub"
    )
    monkeypatch.setitem(sys.modules, "pme.platform.settings", stub)
    monkeypatch.setattr(psycopg, "connect", lambda *a, **k: FakeConnection())
    monkeypatch.setattr(
        module,
        "partition_maintenance",
        lambda conn, *, now: MaintenanceResult(
            created=("trade_2026_03_03",), dropped=(), analyzed=(), skipped=False, deferred=23_977
        ),
    )

    assert module.main(["--now", "2026-03-03"]) == 0
    assert "deferred=23977" in capsys.readouterr().out


def test_a_real_run_reports_the_windows_deferred_total(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from psycopg.pq import TransactionStatus

    import pme.store.partitions as module

    windows = [
        Window(create=(), drop=(), deferred=5),
        Window(create=(), drop=(), deferred=7),
        Window(create=(), drop=()),
        Window(create=(), drop=()),
    ]
    calls: list[str] = []

    class FakeInfo:
        transaction_status = TransactionStatus.IDLE

    class FakeTransaction:
        def __enter__(self) -> Any:
            return self

        def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
            return None

    class FakeConnection:
        info = FakeInfo()

        def transaction(self) -> Any:
            return FakeTransaction()

        def execute(self, statement: Any, params: Any = None) -> Any:
            calls.append("execute")
            return types_ns_res()

        def commit(self) -> None:
            calls.append("commit")

    def types_ns_res() -> Any:
        class Result:
            @staticmethod
            def fetchone() -> tuple[bool]:
                return (True,)

            @staticmethod
            def fetchall() -> list[Any]:
                return []

        return Result()

    monkeypatch.setattr(module, "plan_window", lambda table, now, existing: windows.pop(0))
    monkeypatch.setattr(module, "children", lambda conn, table: [])

    result = module.partition_maintenance(FakeConnection(), now=TODAY)  # type: ignore[arg-type]

    assert result.deferred == 5 + 7 + 0 + 0, result
    assert result.skipped is False
    assert calls[-1] == "commit"


@pytest.mark.integration
@pytest.mark.postgres
def test_db_a_capped_run_never_creates_an_attached_child(scratch_db: Any) -> None:
    from test_partitions import children_of, scratch_connection, scratch_parents

    with scratch_parents(scratch_db), scratch_connection(scratch_db) as conn:
        conn.execute(
            "CREATE TABLE trade_0026_03_02 PARTITION OF trade "
            "FOR VALUES FROM ('0026-03-02') TO ('0026-03-03')"
        )
        conn.execute(
            "CREATE TABLE trade_2026_03_03 PARTITION OF trade "
            "FOR VALUES FROM ('2026-03-03') TO ('2026-03-04')"
        )
        conn.commit()

        result = partition_maintenance(conn, now=TODAY)

        children = children_of(scratch_db, "trade")
        assert result.skipped is False
        assert "trade_2026_03_03" in children
        assert "trade_2026_03_03" not in result.created
        assert set(result.created) & {"trade_0026_03_02", "trade_2026_03_03"} == set()
        assert len([name for name in children if name.startswith("trade_")]) == (
            1 + MAX_CREATE_PER_RUN
        ), children
        assert result.deferred > 0, "the cap did not engage, so the case proves nothing"
