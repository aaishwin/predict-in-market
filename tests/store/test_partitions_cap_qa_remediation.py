"""Independent verification of the F2 remediation: the cap reserves `period` **and** `last`.

Oracles, in order of authority:

* The anchor's `PARTITION INTERVAL AND RETENTION` block fixes the cadences and the drop rule.
* `plan_window`'s own docstring, which promises creation "through the next one", so both
  `partition_start(now)` and the partition after it are mandatory.
* The `42P07` fact: `CREATE TABLE <child> PARTITION OF <parent>` on an already-attached child
  aborts the whole maintenance transaction, so a capped plan must never contain an attached
  child -- including when the attached child *is* one of the two mandatory ones.

Every expected number below is date arithmetic written out from the case's `now`, `existing`
and retention, never read back from `plan_window`. Expected *membership* is derived from the
two rules stated above: the oldest part of the gap gets whatever budget is left over, and the
two mandatory starts are kept regardless.

The `_children` suspicion (that planning reads only *managed* children, so a hand-attached
child whose name the registry cannot place is invisible) is NOT tested here: it needs a live
server and this environment has none. Those cases are marked `postgres` and skip as expected.
"""

from datetime import date, timedelta

import pytest

from pme.store.partitions import (
    MAX_CREATE_PER_RUN,
    PARTITIONED,
    Interval,
    PartitionedTable,
    Window,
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
    """Pin retention per table so a case is about the cap and nothing else (no Settings)."""

    def pin(table: str, interval: Interval, retention: int | None) -> None:
        monkeypatch.setitem(
            PARTITIONED, table, PartitionedTable(table, interval, lambda: retention)
        )

    pin("trade", Interval.DAILY, TRADE_RETENTION)
    pin("book_snapshot_index", Interval.DAILY, BOOK_RETENTION)
    pin("raw_segment", Interval.MONTHLY, None)
    pin("resolution", Interval.MONTHLY, None)


def _starts_of(table: str, names: list[str]) -> set[date]:
    """Parse child names here, independently of the module's parser."""
    out: set[date] = set()
    for name in names:
        parts = name[len(table) + 1 :].split("_")
        year, month = int(parts[0]), int(parts[1])
        day = int(parts[2]) if PARTITIONED[table].interval is Interval.DAILY else 1
        out.add(date(year, month, day))
    return out


def _expected_candidates(table: str, now: date, existing: list[str]) -> list[date]:
    """The candidate starts, hand-derived from the two planning rules.

    Span: from `min(attached starts, period)` to `next_start(period)` inclusive. A start is a
    candidate when it is not attached and its upper bound is not wholly past retention.
    """
    spec = PARTITIONED[table]
    attached = _starts_of(table, existing)
    period = partition_start(table, now)
    retention = spec.retention_days()
    cutoff = None if retention is None else now - timedelta(days=retention)
    step = 1 if spec.interval is Interval.DAILY else 31  # only used to advance, see below

    def advance(start: date) -> date:
        if spec.interval is Interval.DAILY:
            return start + timedelta(days=1)
        return date(start.year + start.month // 12, start.month % 12 + 1, 1)

    def upper(start: date) -> date:
        return advance(start)

    candidates: list[date] = []
    cursor = min(attached | {period})
    last = advance(period)
    assert step  # silence the unused-name linter without changing the arithmetic
    while cursor <= last:
        if cursor not in attached and (cutoff is None or upper(cursor) > cutoff):
            candidates.append(cursor)
        cursor = advance(cursor)
    return candidates


def _assert_cap_contract(table: str, existing: list[str], window: Window) -> list[date]:
    """The full contract, asserted on every scenario. Returns the derived candidate list."""
    attached = _starts_of(table, existing)
    period = partition_start(table, TODAY)
    last = next_start_of(table, period)
    candidates = _expected_candidates(table, TODAY, existing)
    created = set(window.create)

    # 1. the cap, and the shape of the list a caller iterates.
    assert len(window.create) <= MAX_CREATE_PER_RUN, window.create
    assert list(window.create) == sorted(created), "create must be sorted and unique"

    # 2. membership: never an attached child (`42P07`), always a candidate.
    assert created & attached == set(), f"an attached child was proposed: {created & attached}"
    assert created <= set(candidates), f"a non-candidate was created: {created - set(candidates)}"

    # 3. both mandatory starts, whenever they were missing.
    if period not in attached:
        assert period in created, f"{period} missing: today's INSERT has no partition"
    if last not in attached:
        assert last in created, f"{last} missing: the rollover after today has no partition"

    # 4. the accounting identity, against a candidate count computed outside the module.
    assert window.deferred == len(candidates) - len(created), (
        f"deferred {window.deferred} != {len(candidates)} candidates - {len(created)} created"
    )

    # 5. the leftover budget goes to the oldest part of the gap.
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


# --- the two mandatory starts, over both cadences --------------------------------------


@pytest.mark.parametrize(
    ("table", "existing"),
    [
        ("raw_segment", []),
        ("raw_segment", ["raw_segment_0026_03"]),
        ("raw_segment", ["raw_segment_2024_03"]),
        ("raw_segment", ["raw_segment_2026_03"]),  # `period` already attached
        ("raw_segment", ["raw_segment_2026_04"]),  # `last` already attached
        ("raw_segment", ["raw_segment_2026_03", "raw_segment_2026_04"]),  # both attached
        ("trade", []),
        ("trade", ["trade_0026_03_02"]),
        ("trade", ["trade_2026_02_01"]),
        ("trade", ["trade_2026_03_03"]),  # `period` already attached
        ("trade", ["trade_2026_03_04"]),  # `last` already attached
        ("trade", ["trade_2026_03_03", "trade_2026_03_04"]),  # both attached
    ],
)
def test_the_cap_contract_holds_for_every_shape_of_gap(table: str, existing: list[str]) -> None:
    """One assertion set, twelve states, both cadences, computed outside the module."""
    window = plan_window(table, TODAY, existing)

    _assert_cap_contract(table, existing, window)


def test_the_gap_is_capped_so_the_contract_cases_are_not_vacuous() -> None:
    """Guard against a passing sweep that never reached the cap."""
    capped = [
        plan_window("raw_segment", TODAY, ["raw_segment_0026_03"]),
        plan_window("trade", TODAY, ["trade_0026_03_02"]),
    ]

    for window in capped:
        assert len(window.create) == MAX_CREATE_PER_RUN, window.create
        assert window.deferred > 0, "the cap did not engage, so the sweep above proves nothing"


# --- the specific claim: `last` is reserved, and it costs one gap slot -----------------


def test_reserving_the_next_partition_costs_exactly_one_oldest_gap_slot() -> None:
    """24001 candidates, budget 24: 22 oldest-gap months, today, and next month.

    Hand arithmetic: every month from 0026-04 to 2026-04 is 24001 candidates, and the three
    named memberships are the whole contract. The oldest-gap budget is 22 -- one less than it
    would be if only `period` were reserved -- which is the price of the fix and must be paid.
    """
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
        # Daily, 25 candidates (2026-02-08 .. 2026-03-04): 22 oldest + today + tomorrow,
        # so the one deferred day is 2026-03-02 -- the newest non-mandatory start.
        ("trade", ["trade_2026_02_07"], date(2026, 3, 2)),
        # Daily, 26 candidates: the two newest non-mandatory starts go.
        ("trade", ["trade_2026_02_06"], date(2026, 3, 2)),
    ],
)
def test_a_deferred_start_is_the_newest_non_mandatory_one(
    table: str, existing: list[str], expected_missing: date
) -> None:
    """The deferral tail is at the newest end, so a gap never opens under an existing child."""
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
    """`period` is a child, the gap still exceeds 24: `last` is reserved, `period` is not made."""
    existing = ["trade_0026_03_02", "trade_2026_03_03"]

    window = plan_window("trade", TODAY, existing)

    assert TODAY not in window.create, "an attached child was proposed for creation (42P07)"
    assert TOMORROW in window.create
    assert len(window.create) == 24
    # Candidates: 2025-03-03 (the first start whose upper bound is past the cutoff) through
    # 2026-03-04 is (2026-03-04 - 2025-03-03).days + 1 = 367. The attached typo day
    # `trade_0026_03_02` lies outside that span, so the only removal is today's child.
    assert window.deferred == 367 - 1 - 24


def test_last_attached_with_a_capped_gap_creates_today_and_no_duplicate() -> None:
    """The mirror case: tomorrow exists, so only `period` is mandatory and 23 slots remain."""
    existing = ["trade_0026_03_02", "trade_2026_03_04"]

    window = plan_window("trade", TODAY, existing)

    assert TOMORROW not in window.create, "an attached child was proposed for creation (42P07)"
    assert TODAY in window.create
    assert len(window.create) == 24
    # Same 367 candidates, minus tomorrow's attached child; today is a candidate here.
    assert window.deferred == 367 - 1 - 24


# --- `_children` suspicion: needs a server, so it is stated and skipped ----------------


@pytest.mark.postgres
def test_a_hand_attached_child_with_an_impossible_name_is_still_protected() -> None:
    """Suspected weakness, not verified: `_children` drops a child whose name has no date.

    `_children` keeps only names that `_child_start` can place, so a hand-attached child whose
    name encodes no real date (e.g. a zero-padded year that parses, or a name edited by hand)
    is invisible to planning. The question is whether any such child can also make planning
    propose `CREATE TABLE` for a name that already exists, which is `42P07`. Settling it needs
    a server; with none reachable this case skips rather than guessing.
    """
    pytest.skip("needs Postgres: the `_children` visibility question cannot be settled statically")
