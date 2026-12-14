import time
from datetime import date, timedelta

import pytest

from pme.store.partitions import (
    MAX_CREATE_PER_RUN,
    PARTITIONED,
    Interval,
    PartitionedTable,
    Window,
    child_name,
    partition_start,
    plan_window,
)

TODAY = date(2026, 3, 3)
TOMORROW = date(2026, 3, 4)
NEXT_MONTH = date(2026, 4, 1)

TRADE_RETENTION = 365
BOOK_RETENTION = 90


@pytest.fixture(autouse=True)
def _pinned_registry(monkeypatch: pytest.MonkeyPatch) -> None:

    def pin(table: str, interval: Interval, retention: int | None) -> None:
        monkeypatch.setitem(
            PARTITIONED, table, PartitionedTable(table, interval, lambda: retention)
        )

    pin("trade", Interval.DAILY, TRADE_RETENTION)
    pin("book_snapshot_index", Interval.DAILY, BOOK_RETENTION)
    pin("raw_segment", Interval.MONTHLY, None)
    pin("resolution", Interval.MONTHLY, None)


def _starts_of(table: str, names: list[str]) -> set[date]:
    out: set[date] = set()
    for name in names:
        parts = name[len(table) + 1 :].split("_")
        year, month = int(parts[0]), int(parts[1])
        day = int(parts[2]) if PARTITIONED[table].interval is Interval.DAILY else 1
        out.add(date(year, month, day))
    return out


def _expected_candidates(table: str, now: date, existing: list[str]) -> list[date]:
    spec = PARTITIONED[table]
    attached = _starts_of(table, existing)
    period = partition_start(table, now)
    retention = spec.retention_days()
    cutoff = None if retention is None else now - timedelta(days=retention)
    step = 1 if spec.interval is Interval.DAILY else 31

    def advance(start: date) -> date:
        if spec.interval is Interval.DAILY:
            return start + timedelta(days=1)
        return date(start.year + start.month // 12, start.month % 12 + 1, 1)

    def upper(start: date) -> date:
        return advance(start)

    candidates: list[date] = []
    cursor = min(attached | {period})
    last = advance(period)
    assert step
    while cursor <= last:
        if cursor not in attached and (cutoff is None or upper(cursor) > cutoff):
            candidates.append(cursor)
        cursor = advance(cursor)
    return candidates


def _assert_cap_contract(table: str, existing: list[str], window: Window) -> list[date]:
    attached = _starts_of(table, existing)
    period = partition_start(table, TODAY)
    last = next_start_of(table, period)
    candidates = _expected_candidates(table, TODAY, existing)
    created = set(window.create)

    assert len(window.create) <= MAX_CREATE_PER_RUN, window.create
    assert list(window.create) == sorted(created), "create must be sorted and unique"

    assert created & attached == set(), f"an attached child was proposed: {created & attached}"
    assert created <= set(candidates), f"a non-candidate was created: {created - set(candidates)}"

    if period not in attached:
        assert period in created, f"{period} missing: today's INSERT has no partition"
    if last not in attached:
        assert last in created, f"{last} missing: the rollover after today has no partition"

    assert window.deferred == len(candidates) - len(created), (
        f"deferred {window.deferred} != {len(candidates)} candidates - {len(created)} created"
    )

    spare = MAX_CREATE_PER_RUN - len(created & {period, last})
    optional = [start for start in candidates if start not in {period, last}]
    if len(candidates) > MAX_CREATE_PER_RUN:
        assert created >= set(optional[:spare]), (
            f"the oldest gap starts were dropped: {set(optional[:spare]) - created}"
        )
    return candidates


def next_start_of(table: str, start: date) -> date:
    if PARTITIONED[table].interval is Interval.DAILY:
        return start + timedelta(days=1)
    return date(start.year + start.month // 12, start.month % 12 + 1, 1)


@pytest.mark.parametrize(
    ("table", "existing"),
    [
        ("raw_segment", []),
        ("raw_segment", ["raw_segment_0026_03"]),
        ("raw_segment", ["raw_segment_2024_03"]),
        ("raw_segment", ["raw_segment_2026_03"]),
        ("raw_segment", ["raw_segment_2026_04"]),
        ("raw_segment", ["raw_segment_2026_03", "raw_segment_2026_04"]),
        ("trade", []),
        ("trade", ["trade_0026_03_02"]),
        ("trade", ["trade_2026_02_01"]),
        ("trade", ["trade_2026_03_03"]),
        ("trade", ["trade_2026_03_04"]),
        ("trade", ["trade_2026_03_03", "trade_2026_03_04"]),
    ],
)
def test_the_cap_contract_holds_for_every_shape_of_gap(table: str, existing: list[str]) -> None:
    window = plan_window(table, TODAY, existing)

    _assert_cap_contract(table, existing, window)


def test_the_gap_is_capped_so_the_contract_cases_are_not_vacuous() -> None:
    capped = [
        plan_window("raw_segment", TODAY, ["raw_segment_0026_03"]),
        plan_window("trade", TODAY, ["trade_0026_03_02"]),
    ]

    for window in capped:
        assert len(window.create) == MAX_CREATE_PER_RUN, window.create
        assert window.deferred > 0, "the cap did not engage, so the sweep above proves nothing"


def test_reserving_the_next_partition_costs_exactly_one_oldest_gap_slot() -> None:
    existing = ["raw_segment_0026_03"]

    window = plan_window("raw_segment", TODAY, existing)

    assert len(window.create) == 24
    assert window.create[0] == date(26, 4, 1), "the oldest gap month must still be created"
    assert window.create[21] == date(28, 1, 1), "22nd oldest gap month: 0026-04 + 21 months"
    assert window.create[22] == date(2026, 3, 1), "today sits in the reserved slot"
    assert window.create[23] == NEXT_MONTH, "the next partition sits in the reserved slot"
    assert window.deferred == 24_001 - 24


@pytest.mark.parametrize(
    ("table", "existing", "expected_missing"),
    [
        ("trade", ["trade_2026_02_07"], date(2026, 3, 2)),
        ("trade", ["trade_2026_02_06"], date(2026, 3, 2)),
    ],
)
def test_a_deferred_start_is_the_newest_non_mandatory_one(
    table: str, existing: list[str], expected_missing: date
) -> None:
    window = plan_window(table, TODAY, existing)
    created = set(window.create)

    assert len(created) + window.deferred == len(_expected_candidates(table, TODAY, existing))
    assert expected_missing not in created, f"{expected_missing} should have been deferred"
    assert min(created) == _expected_candidates(table, TODAY, existing)[0]


def test_a_26_candidate_gap_defers_two_and_keeps_both_mandatory_starts() -> None:
    window = plan_window("trade", TODAY, ["trade_2026_02_06"])

    assert len(window.create) == 24
    assert window.deferred == 2
    assert TODAY in window.create and TOMORROW in window.create


def test_period_attached_with_a_capped_gap_still_creates_the_next_day() -> None:
    existing = ["trade_0026_03_02", "trade_2026_03_03"]

    window = plan_window("trade", TODAY, existing)

    assert TODAY not in window.create, "an attached child was proposed for creation (42P07)"
    assert TOMORROW in window.create
    assert len(window.create) == 24
    assert window.deferred == 367 - 1 - 24


def test_last_attached_with_a_capped_gap_creates_today_and_no_duplicate() -> None:
    existing = ["trade_0026_03_02", "trade_2026_03_04"]

    window = plan_window("trade", TODAY, existing)

    assert TOMORROW not in window.create, "an attached child was proposed for creation (42P07)"
    assert TODAY in window.create
    assert len(window.create) == 24
    assert window.deferred == 367 - 1 - 24


@pytest.mark.postgres
def test_a_hand_attached_child_with_an_impossible_name_is_still_protected() -> None:
    pytest.skip("needs Postgres: the `_children` visibility question cannot be settled statically")


@pytest.mark.parametrize(
    ("table", "now", "existing", "candidates", "oldest", "mandatory"),
    [
        pytest.param(
            "trade",
            date(2026, 1, 1),
            ["trade_1900_01_01"],
            367,
            date(2025, 1, 1),
            (date(2026, 1, 1), date(2026, 1, 2)),
            id="daily-far-off-child",
        ),
        pytest.param(
            "raw_segment",
            date(2026, 1, 1),
            ["raw_segment_1900_01"],
            1_513,
            date(1900, 2, 1),
            (date(2026, 1, 1), date(2026, 2, 1)),
            id="monthly-far-off-child",
        ),
    ],
)
def test_a_far_off_existing_child_still_bounds_the_create_window_arithmetically(
    table: str,
    now: date,
    existing: list[str],
    candidates: int,
    oldest: date,
    mandatory: tuple[date, date],
) -> None:
    window = plan_window(table, now, existing)

    missing = _expected_candidates(table, now, existing)
    assert len(missing) == candidates
    assert len(window.create) == MAX_CREATE_PER_RUN
    assert window.create == tuple(sorted(set(window.create)))
    assert window.create[0] == oldest, "the oldest gap start must survive the cap"
    assert window.create[-2:] == mandatory, "today and the next partition are mandatory"
    created_names = {child_name(table, start) for start in window.create}
    assert created_names.isdisjoint(existing), (
        f"an attached child was proposed: {created_names & set(existing)}"
    )
    assert len(created_names) == len(window.create), "the create list repeats a partition"
    assert window.deferred == len(missing) - len(window.create) == candidates - MAX_CREATE_PER_RUN


def test_a_far_off_daily_child_is_planned_without_walking_the_missing_days() -> None:
    started = time.perf_counter()

    window = plan_window("trade", date(2026, 1, 1), ["trade_1900_01_01"])

    elapsed_s = time.perf_counter() - started
    assert len(window.create) == MAX_CREATE_PER_RUN
    assert elapsed_s < 1.0, f"planning a capped window took {elapsed_s:.3f} s"


@pytest.mark.parametrize(
    ("table", "existing"),
    [
        ("trade", ["trade_2026_03_03", "trade_2026_03_04"]),
        ("raw_segment", ["raw_segment_2026_03", "raw_segment_2026_04"]),
    ],
)
def test_a_window_with_no_missing_partition_returns_empty_create(
    table: str, existing: list[str]
) -> None:
    window = plan_window(table, TODAY, existing)

    assert window.create == ()
    assert window.deferred == 0
