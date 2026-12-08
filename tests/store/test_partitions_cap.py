"""`MAX_CREATE_PER_RUN`: the cap, the `period` reinsertion, and what it must never break.

Oracles for every case below:

* the anchor's `PARTITION INTERVAL AND RETENTION` block (lines 258-267), which fixes the
  cadences and the drop rule (`DETACH when upper_bound <= now() - retention`), and
* the failure the cap must not introduce: a run that defers today's partition turns the next
  `INSERT` into `no partition of relation "trade" found for row`.

`plan_window` is pure, so the planning cases need no database. The `42P07` cases are the ones
the `period` reinsertion could break: `CREATE TABLE` for an already-attached child aborts the
whole maintenance transaction (`42P07`). Most of those are asserted on the plan; the last case
in the file runs the real thing against Postgres, and is skipped where no server answers.

Every expected count is arithmetic written out from each case's `now`, `existing` and retention,
never read back from the implementation. `now` is 2026-03-03 throughout, so the daily window
ends at 2026-03-04 and the monthly one at 2026-04-01.
"""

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

# The anchor's windows (lines 259-260). Pinned per case so a case never depends on ambient
# settings: `raw_segment` and `resolution` are the anchor's "retain indefinitely" rows.
TRADE_RETENTION = 365
BOOK_RETENTION = 90


@pytest.fixture
def retention_of(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Pin one table's retention so a case is about the cap and nothing else."""

    def replace(table: str, interval: Interval, retention: int | None) -> None:
        monkeypatch.setitem(
            PARTITIONED, table, PartitionedTable(table, interval, lambda: retention)
        )

    return replace


@pytest.fixture(autouse=True)
def _pinned_registry(retention_of: Any) -> None:
    """The registry's two retained tables, pinned to the anchor's numbers."""
    retention_of("trade", Interval.DAILY, TRADE_RETENTION)
    retention_of("book_snapshot_index", Interval.DAILY, BOOK_RETENTION)
    retention_of("raw_segment", Interval.MONTHLY, None)
    retention_of("resolution", Interval.MONTHLY, None)


def _start_of(table: str, name: str) -> date:
    """The partition start a child name encodes, parsed here rather than by the module."""
    parts = name[len(table) + 1 :].split("_")
    year, month = int(parts[0]), int(parts[1])
    day = int(parts[2]) if PARTITIONED[table].interval is Interval.DAILY else 1
    return date(year, month, day)


def _assert_window_invariants(table: str, existing: list[str], window: Window) -> None:
    """The cap's contract, asserted on every scenario rather than on one."""
    today = partition_start(table, TODAY)
    attached = {_start_of(table, name) for name in existing}
    assert len(window.create) <= MAX_CREATE_PER_RUN, window.create
    assert window.create == tuple(sorted(window.create)), "create must stay sorted"
    assert window.deferred >= 0
    # The whole point of the reinsertion: today is never in the deferred tail.
    assert today in window.create or today in attached, (
        f"{table}: today {today} is neither created nor attached; the next INSERT fails"
    )


# --- the cap itself --------------------------------------------------------------------


def test_the_cap_is_24() -> None:
    """Pinned: a silent change to the constant is a change to the worst-case DDL span."""
    assert MAX_CREATE_PER_RUN == 24


def test_a_typo_year_in_a_monthly_child_name_is_capped_and_deferred() -> None:
    """`raw_segment_0026_03` makes the refill span two millennia; retention is `None`.

    Candidates by hand: every month from 0026-03 to 2026-04 inclusive (24002), minus the
    attached 0026-03, so 24001. The cap keeps 24 and the rest is `deferred`.
    """
    existing = ["raw_segment_0026_03"]

    window = plan_window("raw_segment", TODAY, existing)

    assert len(window.create) == MAX_CREATE_PER_RUN
    assert window.create == tuple(sorted(window.create))
    # Two of the 24 slots are mandatory: today's partition and the next one. So the oldest-gap
    # budget is 22, not 23 — the count moved when the cap learned to reserve `next_start`.
    assert window.create[:22] == tuple(
        date(26 + (3 + n) // 12, (3 + n) % 12 + 1, 1) for n in range(22)
    )
    assert partition_start("raw_segment", TODAY) in window.create
    assert NEXT_MONTH in window.create
    assert window.deferred == 24_001 - MAX_CREATE_PER_RUN
    assert window.deferred == 23_977


def test_the_capped_window_keeps_todays_partition_and_not_only_the_oldest() -> None:
    """Truncating from the front would keep only year-26 months and defer today."""
    window = plan_window("raw_segment", TODAY, ["raw_segment_0026_03"])

    assert partition_start("raw_segment", TODAY) in window.create
    assert window.create[-1] == NEXT_MONTH, "the next partition must survive the re-sort too"
    assert window.create[-2] == date(2026, 3, 1), "today is beside it, not instead of it"
    assert window.create[0] == date(26, 4, 1), "the oldest gap month must still be created"


def test_the_period_reinsertion_reorders_it_and_never_duplicates() -> None:
    window = plan_window("raw_segment", TODAY, ["raw_segment_0026_03"])

    assert len(set(window.create)) == len(window.create)
    assert window.create.count(partition_start("raw_segment", TODAY)) == 1


# --- the `42P07` risk: `period` already a child while the gap still exceeds the cap ----


def test_period_already_a_monthly_child_is_never_proposed_for_creation() -> None:
    """`CREATE TABLE raw_segment_2026_03` on an attached child is `42P07`; the run aborts."""
    existing = ["raw_segment_0026_03", "raw_segment_2026_03"]

    window = plan_window("raw_segment", TODAY, existing)

    assert partition_start("raw_segment", TODAY) not in window.create
    assert child_name("raw_segment", TODAY) not in {
        child_name("raw_segment", start) for start in window.create
    }
    assert len(window.create) == MAX_CREATE_PER_RUN
    # One fewer candidate than the typo-only case: the attached current month is not one.
    assert window.deferred == 24_001 - 1 - MAX_CREATE_PER_RUN


def test_period_already_a_daily_child_is_never_proposed_for_creation() -> None:
    """The daily form of the same `42P07` risk, with the gap still over the cap.

    Candidates by hand: 2025-03-03 (the retention cutoff) .. 2026-03-04 inclusive = 367,
    minus the attached typo day and today = 365.
    """
    existing = ["trade_0026_03_02", "trade_2026_03_03"]

    window = plan_window("trade", TODAY, existing)

    assert partition_start("trade", TODAY) not in window.create
    assert len(window.create) == MAX_CREATE_PER_RUN
    # 367 candidates in the retention-bounded span, minus today's attached child.
    assert window.deferred == 366 - MAX_CREATE_PER_RUN
    assert window.create[0] == date(2025, 3, 3)


def test_every_created_child_is_absent_from_the_existing_set() -> None:
    """The `42P07` invariant in general form across a capped window."""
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


# --- the cap boundary: 24, 25 and 31 candidates ---------------------------------------


@pytest.mark.parametrize(
    ("oldest", "expected_created", "expected_deferred"),
    [
        (date(2026, 2, 8), 24, 0),  # 2026-02-09 .. 2026-03-04 is exactly 24: no cap
        (date(2026, 2, 7), 24, 1),  # 25 candidates: one deferred
        (date(2026, 2, 1), 24, 7),  # 31 candidates: seven deferred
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
    """25 candidates against a cap of 24: exactly one day is deferred, and not a mandatory one.

    `partition_start(now)` and the partition after it are both reserved before the oldest gap
    gets the remainder, because `plan_window` promises creation "through the next one" and a
    rollover with no partition behind it fails every INSERT until the next run.
    """
    window = plan_window("trade", TODAY, [child_name("trade", date(2026, 2, 7))])

    assert window.create[0] == date(2026, 2, 8), "the oldest gap day must still be created"
    assert partition_start("trade", TODAY) in window.create
    assert TOMORROW in window.create, "the next partition is mandatory, not deferred"
    assert len(window.create) == MAX_CREATE_PER_RUN
    assert window.deferred == 1, "25 candidates against a cap of 24 defers exactly one"


# --- monthly ---------------------------------------------------------------------------


def test_a_two_year_monthly_gap_is_capped_at_24_one_month_partitions() -> None:
    """Candidates by hand: 2024-04 .. 2026-04 is 25 months, so one is deferred."""
    window = plan_window("raw_segment", TODAY, ["raw_segment_2024_03"])

    assert len(window.create) == MAX_CREATE_PER_RUN
    assert window.create[0] == date(2024, 4, 1)
    assert window.create[-1] == NEXT_MONTH
    assert partition_start("raw_segment", TODAY) in window.create
    assert window.deferred == 1


def test_a_monthly_table_under_retention_drops_the_typo_child_and_keeps_today(
    retention_of: Any,
) -> None:
    """A monthly parent that is retained hits the same two rules: drop past, keep today."""
    retention_of("raw_segment", Interval.MONTHLY, 31)

    window = plan_window("raw_segment", TODAY, ["raw_segment_0026_03"])

    assert window.drop == ("raw_segment_0026_03",)
    assert partition_start("raw_segment", TODAY) in window.create
    assert len(window.create) <= MAX_CREATE_PER_RUN


# --- idempotency: feed a run's `create` back as `existing` -----------------------------


def test_replaying_a_capped_run_never_re_creates_and_shrinks_deferred() -> None:
    """`42P07` as a loop: each run's output becomes the next run's `existing`."""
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
    """Once the gap is filled the cap is inert: today and the next partition, nothing more."""
    window = plan_window("trade", TODAY, ["trade_2026_03_02"])

    assert window.create == (date(2026, 3, 3), date(2026, 3, 4))
    assert window.deferred == 0


# --- the invariant sweep over the states the brief names -------------------------------


@pytest.mark.parametrize("table", ["raw_segment", "trade"])
@pytest.mark.parametrize("case", ["none", "three-months", "two-years", "typo-year", "today-exists"])
def test_invariant_sweep(table: str, case: str) -> None:
    """`len(create) <= 24`, sorted, `deferred == candidates - created`, today kept."""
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

    _assert_window_invariants(table, existing, window)


@pytest.mark.parametrize("table", ["raw_segment", "trade"])
def test_deferred_plus_created_equals_the_candidate_count(table: str) -> None:
    """The accounting identity, with the candidate count recomputed here.

    Candidates are every partition start in the span that is neither attached nor wholly past
    retention. For the monthly table the span is 0026-03 .. 2026-04; for the daily one it is
    0025-03-03 (the cutoff the drop rule leaves) .. 2026-03-04.
    """
    typo = child_name(table, date(26, 3, 2 if table == "trade" else 1))

    window = plan_window(table, TODAY, [typo])

    if table == "raw_segment":
        candidates = (2026 - 26) * 12 + (4 - 3) + 1 - 1  # 0026-03 excluded, 2026-04 included
    else:
        candidates = (TOMORROW - date(2025, 3, 3)).days + 1  # the typo day is outside the span
    assert len(window.create) + window.deferred == candidates


# --- the validation must still fire before the cap may swallow it ----------------------


def test_the_cap_does_not_swallow_a_short_retention_window(retention_of: Any) -> None:
    retention_of("trade", Interval.DAILY, 0)

    with pytest.raises(ValueError, match="RETENTION_DAYS_TRADE"):
        plan_window("trade", TODAY, ["trade_0026_03_02"])


def test_a_monthly_interval_under_31_days_still_raises_before_planning(retention_of: Any) -> None:
    retention_of("raw_segment", Interval.MONTHLY, 30)

    with pytest.raises(ValueError, match="raw_segment"):
        plan_window("raw_segment", TODAY, ["raw_segment_0026_03"])


def test_maintenance_rejects_a_short_window_before_any_planning(retention_of: Any) -> None:
    """No usable connection: the `ValueError` must precede the lock and the DDL."""
    retention_of("trade", Interval.DAILY, 0)

    class Exploding:
        info = None

        def transaction(self) -> Any:  # pragma: no cover - must never be reached
            raise AssertionError("the window check must run before the transaction")

    with pytest.raises(ValueError, match="RETENTION_DAYS_TRADE"):
        partition_maintenance(Exploding(), now=TODAY)  # type: ignore[arg-type]


# --- the dataclass defaults ------------------------------------------------------------


def test_window_deferred_defaults_to_zero_and_stays_equal() -> None:
    old = Window(create=(TODAY,), drop=("trade_2026_01_01",))

    assert old.deferred == 0
    assert old == Window(create=(TODAY,), drop=("trade_2026_01_01",), deferred=0)


def test_maintenance_result_deferred_defaults_to_zero_and_stays_equal() -> None:
    plain = MaintenanceResult(created=(), dropped=(), analyzed=(), skipped=True)

    assert plain.deferred == 0
    assert plain == MaintenanceResult(created=(), dropped=(), analyzed=(), skipped=True, deferred=0)


def test_main_prints_the_deferred_count(monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    """`main()` is the deploy step; an operator needs the deferral in its one line."""
    import sys
    import types

    import psycopg

    import pme.store.partitions as module

    class FakeConnection:
        def __enter__(self) -> Any:
            return self

        def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
            return None

    # `main` imports `settings` inside the body and needs the fail-closed keys, which this
    # process does not carry; a stub keeps the case about the printed line.
    stub = types.ModuleType("pme.platform.settings")
    stub.settings = types.SimpleNamespace(postgres_dsn="postgresql://stub/stub")  # type: ignore[attr-defined]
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
    """`partition_maintenance` sums `window.deferred`, so one typo'd day is visible there."""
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
    monkeypatch.setattr(module, "_children", lambda conn, table: [])

    result = module.partition_maintenance(FakeConnection(), now=TODAY)  # type: ignore[arg-type]

    assert result.deferred == 5 + 7 + 0 + 0, result
    assert result.skipped is False
    assert calls[-1] == "commit"


# --- the same invariant against a real server -------------------------------------------


@pytest.mark.integration
@pytest.mark.postgres
def test_db_a_capped_run_never_creates_an_attached_child(scratch_db: Any) -> None:
    """The `42P07` invariant executed: a typo'd year and today's child already attached.

    `partition_maintenance` plans against `pg_inherits`, so `period` is only a candidate when
    the child is genuinely missing. If the reinsertion ever put an attached child in `create`,
    the `CREATE TABLE ... PARTITION OF` would raise `42P07` and abort the run's one transaction
    -- the whole point of the cap is to make the worst case survivable, not to trade a slow run
    for a failed one. Postgres only; skipped without a server.
    """
    from tests.store.test_partitions import children_of, scratch_connection, scratch_parents

    with scratch_parents(scratch_db), scratch_connection(scratch_db) as conn:
        conn.execute(
            "CREATE TABLE trade_0026_03_02 PARTITION OF trade "
            "FOR VALUES FROM ('0026-03-02') TO ('0026-03-03')"
        )
        conn.execute(
            "CREATE TABLE trade_2026_03_03 PARTITION OF trade "
            "FOR VALUES FROM ('2026-03-03') TO ('2026-03-04')"
        )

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
