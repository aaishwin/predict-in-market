"""Partition registry, child names, fence and window planning (plan Task 1).

The pure half runs with no database at all: names, fences, windows and the exact SQL
the emitters produce. The database half carries `integration` and `db` in the test name,
so `-k "not db"` deselects it, and `tests/conftest.py` skips it when port 5432 is down.

That half runs against the session's scratch database (`tests/store/conftest.py`) and
creates its stand-in parents in a schema of its own. Migration 0002 already creates the
four real parents in `public`, and `pme.store.partitions` resolves every name through the
search path, so the stand-ins are reachable without touching a table the migrations own:
`DROP SCHEMA ... CASCADE` removes exactly what `scratch_parents` created.
"""

import contextlib
import os
import re
import subprocess
import sys
from collections.abc import Iterator
from datetime import date
from typing import Any, cast

import psycopg
import pytest
from psycopg import sql

from pme.store.partitions import (
    PARTITIONED,
    Interval,
    PartitionedTable,
    child_name,
    create_partition_sql,
    detach_sql,
    drop_sql,
    is_child_name,
    is_partition_child,
    next_start,
    partition_maintenance,
    partition_start,
    plan_window,
)

DSN = os.environ.get("POSTGRES_DSN", "postgresql://postgres:postgres@localhost:5432/pme")
# `Settings` fields with no default (anchor line 535). The import test proves this module
# never needs them, which is what lets `alembic/env.py` import it with only a DSN.
FAIL_CLOSED = (
    "CONFLATION_INTERVAL_MS_KALSHI",
    "LADDER_CLIP_MICROS",
    "LADDER_CLIP_BASIS",
    "FILL_RISK_MICROS",
    "OPPORTUNITY_DECAY_FLOOR_MICROS",
)

IMPORT_CODE = (
    "import sys\nimport pme.store.partitions\nprint('pme.platform.settings' in sys.modules)\n"
)


@pytest.fixture
def interval_of(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Replace one registry entry, for retention and cadence cases a real setting cannot reach."""

    def replace(table: str, interval: Interval, retention: int | None) -> None:
        monkeypatch.setitem(
            PARTITIONED, table, PartitionedTable(table, interval, lambda: retention)
        )

    return replace


# --- cadence and names -----------------------------------------------------------------


def test_monthly_partition_start_is_the_first_of_the_month() -> None:
    assert partition_start("raw_segment", date(2026, 3, 17)) == date(2026, 3, 1)
    assert next_start("raw_segment", date(2026, 3, 1)) == date(2026, 4, 1)


def test_monthly_next_start_rolls_over_the_year() -> None:
    assert next_start("resolution", date(2026, 12, 1)) == date(2027, 1, 1)


def test_daily_partition_start_is_the_day_itself() -> None:
    assert partition_start("trade", date(2026, 3, 2)) == date(2026, 3, 2)
    assert next_start("trade", date(2026, 3, 2)) == date(2026, 3, 3)


def test_daily_next_start_rolls_over_the_year() -> None:
    assert next_start("book_snapshot_index", date(2026, 12, 31)) == date(2027, 1, 1)


def test_child_name_per_cadence() -> None:
    assert child_name("raw_segment", date(2026, 3, 1)) == "raw_segment_2026_03"
    assert child_name("trade", date(2026, 3, 2)) == "trade_2026_03_02"
    # Zero padding is what makes a lexicographic sort chronological.
    assert child_name("trade", date(2026, 1, 9)) == "trade_2026_01_09"


# --- the fence (D-P4-01) ---------------------------------------------------------------


def test_daily_child_matches_its_table() -> None:
    assert is_child_name("trade", "trade_2026_03_02") is True
    assert is_partition_child("trade_2026_03_02") is True


def test_monthly_prefix_is_not_a_daily_child() -> None:
    """`trade_2026_03` would be a child of a monthly table, and `trade` is daily."""
    assert is_child_name("trade", "trade_2026_03") is False
    assert is_partition_child("trade_2026_03") is False


def test_monthly_child_matches_its_table() -> None:
    assert is_child_name("raw_segment", "raw_segment_2026_03") is True
    assert is_partition_child("raw_segment_2026_03") is True


def test_a_table_outside_the_registry_is_never_fenced() -> None:
    assert is_partition_child("market_2026_03") is False


def test_plain_and_truncated_names_are_not_children() -> None:
    assert is_partition_child("trade") is False
    assert is_partition_child("raw_segment") is False
    assert is_partition_child("trade_2026_03_0") is False
    assert is_partition_child("raw_segment_2026_0") is False
    assert is_partition_child("trade_2026_03_02_extra") is False


def test_a_name_that_is_not_a_date_is_fenced_but_never_planned() -> None:
    """D-P4-01 fences a *pattern*, so a live child with an impossible date is fenced.

    PostgreSQL accepts `trade_2026_13_01` as a partition name, so the fence has to cover
    it or `alembic check` proposes dropping a real child. Planning is the other half: it
    needs bounds, so a name that encodes no date must not enter the create or drop window.
    """
    assert is_partition_child("trade_2026_13_01") is True
    assert is_child_name("trade", "trade_2026_13_01") is True
    assert is_partition_child("raw_segment_2026_00") is True
    # Passing the impossible name as an existing child changes nothing: no drop, and the
    # create window still starts at `now` rather than at an unplaceable start.
    window = plan_window("trade", date(2026, 3, 2), ["trade_2026_13_01"])
    assert window.create == (date(2026, 3, 2), date(2026, 3, 3))
    assert window.drop == ()


# --- windows ---------------------------------------------------------------------------


def test_a_fresh_table_creates_nows_partition_and_the_next() -> None:
    now = date(2026, 3, 2)
    assert plan_window("trade", now, []).create == (date(2026, 3, 2), date(2026, 3, 3))
    assert plan_window("raw_segment", now, []).create == (date(2026, 3, 1), date(2026, 4, 1))


def test_a_complete_window_creates_nothing() -> None:
    existing = ["trade_2026_03_02", "trade_2026_03_03"]
    assert plan_window("trade", date(2026, 3, 2), existing).create == ()


def test_a_skipped_month_is_refilled() -> None:
    window = plan_window("raw_segment", date(2026, 5, 15), ["raw_segment_2026_03"])
    assert window.create == (date(2026, 4, 1), date(2026, 5, 1), date(2026, 6, 1))
    assert window.drop == ()


def test_a_skipped_day_is_refilled(interval_of: Any) -> None:
    interval_of("trade", Interval.DAILY, 30)
    existing = ["trade_2026_03_02", "trade_2026_03_05"]
    window = plan_window("trade", date(2026, 3, 5), existing)
    assert window.create == (date(2026, 3, 3), date(2026, 3, 4), date(2026, 3, 6))


def test_a_child_whose_upper_bound_is_now_minus_retention_is_dropped(interval_of: Any) -> None:
    """The boundary the plan names: 2026-03-06 ends exactly at `now - 3 days`."""
    interval_of("trade", Interval.DAILY, 3)
    existing = [f"trade_2026_03_{day:02d}" for day in range(6, 12)]
    window = plan_window("trade", date(2026, 3, 10), existing)
    assert window.drop == ("trade_2026_03_06",)
    assert window.create == ()


def test_one_day_inside_the_boundary_is_kept(interval_of: Any) -> None:
    interval_of("trade", Interval.DAILY, 3)
    existing = [f"trade_2026_03_{day:02d}" for day in range(6, 12)]
    window = plan_window("trade", date(2026, 3, 10), existing)
    assert "trade_2026_03_07" not in window.drop


def test_retention_none_never_drops() -> None:
    existing = ["raw_segment_2025_01", "raw_segment_2025_02", "raw_segment_2026_03"]
    window = plan_window("raw_segment", date(2026, 3, 15), existing)
    assert window.drop == ()


def test_a_gap_older_than_retention_is_not_created_only_to_be_dropped(interval_of: Any) -> None:
    interval_of("trade", Interval.DAILY, 2)
    existing = ["trade_2026_03_02", "trade_2026_03_10"]
    window = plan_window("trade", date(2026, 3, 10), existing)
    # 03-03..03-07 end on or before `now - 2 days`, so a month-long gap is skipped.
    assert window.create == (date(2026, 3, 8), date(2026, 3, 9), date(2026, 3, 11))


def test_names_that_are_not_children_are_ignored() -> None:
    window = plan_window("trade", date(2026, 3, 2), ["venue", "trade_2026_03"])
    assert window.create == (date(2026, 3, 2), date(2026, 3, 3))


# --- the retention invariant -----------------------------------------------------------


def test_a_monthly_interval_under_a_month_of_retention_is_rejected_by_name(
    interval_of: Any,
) -> None:
    interval_of("trade", Interval.MONTHLY, 30)
    with pytest.raises(ValueError, match="trade: a monthly partition spans up to 31 days"):
        plan_window("trade", date(2026, 3, 2), [])


def test_a_monthly_interval_at_a_month_of_retention_is_accepted(interval_of: Any) -> None:
    interval_of("raw_segment", Interval.MONTHLY, 31)
    assert plan_window("raw_segment", date(2026, 3, 2), []).create == (
        date(2026, 3, 1),
        date(2026, 4, 1),
    )


def test_a_zero_day_retention_is_rejected_for_a_daily_interval(interval_of: Any) -> None:
    interval_of("trade", Interval.DAILY, 0)
    with pytest.raises(ValueError, match="trade"):
        plan_window("trade", date(2026, 3, 2), [])


def test_maintenance_rejects_a_short_window_before_it_touches_the_connection(
    interval_of: Any,
) -> None:
    """The check runs before the advisory lock, so a bad window costs no lock and no DDL."""
    interval_of("trade", Interval.MONTHLY, 30)
    with pytest.raises(ValueError, match="trade"):
        partition_maintenance(cast(Any, None), now=date(2026, 3, 2))


# --- the registry ----------------------------------------------------------------------


def test_an_unknown_table_raises_key_error_naming_it() -> None:
    with pytest.raises(KeyError, match="nope"):
        partition_start("nope", date(2026, 3, 2))
    with pytest.raises(KeyError, match="nope"):
        next_start("nope", date(2026, 3, 2))
    with pytest.raises(KeyError, match="nope"):
        child_name("nope", date(2026, 3, 2))
    with pytest.raises(KeyError, match="nope"):
        is_child_name("nope", "nope_2026_03")


def test_the_registry_holds_the_anchors_four_partitioned_tables() -> None:
    assert {name: spec.interval for name, spec in PARTITIONED.items()} == {
        "raw_segment": Interval.MONTHLY,
        "book_snapshot_index": Interval.DAILY,
        "trade": Interval.DAILY,
        "resolution": Interval.MONTHLY,
    }


def test_retention_callables_read_settings_and_hold_no_literal() -> None:
    from pme.platform.settings import settings

    assert PARTITIONED["trade"].retention_days() == settings.retention_days_trade
    assert PARTITIONED["book_snapshot_index"].retention_days() == settings.retention_days_book_index
    assert PARTITIONED["raw_segment"].retention_days() is None
    assert PARTITIONED["resolution"].retention_days() is None


def test_importing_the_module_needs_no_settings_and_builds_none() -> None:
    """D-P4-02 and D-P4-07: `alembic/env.py` imports this with only a DSN in the environment."""
    env = {
        key: value
        for key, value in os.environ.items()
        if key not in FAIL_CLOSED and not key.startswith("RETENTION_DAYS")
    }
    result = subprocess.run(
        [sys.executable, "-c", IMPORT_CODE],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "False", "importing the module constructed Settings"


# --- the emitters ----------------------------------------------------------------------


def test_create_partition_sql_daily_is_exact() -> None:
    assert create_partition_sql("trade", date(2026, 3, 2)) == (
        'CREATE TABLE "trade_2026_03_02" PARTITION OF "trade" '
        "FOR VALUES FROM ('2026-03-02'::date) TO ('2026-03-03'::date)"
    )


def test_create_partition_sql_monthly_is_exact() -> None:
    assert create_partition_sql("raw_segment", date(2026, 3, 1)) == (
        'CREATE TABLE "raw_segment_2026_03" PARTITION OF "raw_segment" '
        "FOR VALUES FROM ('2026-03-01'::date) TO ('2026-04-01'::date)"
    )


def test_create_partition_sql_rejects_a_misaligned_start() -> None:
    with pytest.raises(ValueError, match="raw_segment: 2026-03-15 is not a monthly"):
        create_partition_sql("raw_segment", date(2026, 3, 15))


def test_detach_and_drop_sql_are_exact() -> None:
    assert detach_sql("trade_2026_03_02") == (
        'ALTER TABLE "trade" DETACH PARTITION "trade_2026_03_02"'
    )
    assert drop_sql("trade_2026_03_02") == 'DROP TABLE IF EXISTS "trade_2026_03_02"'


def test_detach_sql_rejects_something_that_is_not_a_child() -> None:
    with pytest.raises(ValueError, match="not a partition child"):
        detach_sql("market_2026_03")
    with pytest.raises(ValueError, match="not a partition child"):
        drop_sql("trade_2026_03")


# --- the database half -----------------------------------------------------------------

# The stand-in parents live in a schema of their own, because migration 0002 already creates
# the four real parents in `public`. `pme.store.partitions` resolves every name through the
# search path, so a connection pointed here finds the stand-ins and leaves the migrated
# tables alone; `DROP SCHEMA ... CASCADE` removes exactly what this module created.
SCRATCH_SCHEMA = "scratch_partitions"

CREATE_STANDIN = sql.SQL("CREATE TABLE {} (dt date NOT NULL) PARTITION BY RANGE (dt)")
DROP_STANDIN = sql.SQL("DROP TABLE IF EXISTS {} CASCADE")
CREATE_SCHEMA = sql.SQL("CREATE SCHEMA {}")
DROP_SCHEMA = sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE")


def scratch_connection(scratch_db: Any) -> psycopg.Connection[Any]:
    """A connection to the scratch database whose search path finds the stand-in parents."""
    return psycopg.connect(scratch_db.dsn, options=f"-c search_path={SCRATCH_SCHEMA}")


@contextlib.contextmanager
def scratch_parents(scratch_db: Any) -> Iterator[None]:
    """Create the four registry parents in `SCRATCH_SCHEMA`, then drop that schema.

    The stand-ins are minimal on purpose: the same name, a `NOT NULL date` partition key and
    the same `RANGE (dt)` strategy, which is all this module's DDL needs to see. Dropping
    the schema removes exactly what was created here — never a table the migrations own.
    """
    with scratch_connection(scratch_db) as conn:
        # The identifiers are frozen registry names quoted by `Identifier`, and the schema is
        # a module constant; no caller input reaches this text.
        # pi-lens-ignore: python-sql-injection
        conn.execute(DROP_SCHEMA.format(sql.Identifier(SCRATCH_SCHEMA)))
        # pi-lens-ignore: python-sql-injection
        conn.execute(CREATE_SCHEMA.format(sql.Identifier(SCRATCH_SCHEMA)))
        for table in PARTITIONED:
            # pi-lens-ignore: python-sql-injection
            conn.execute(CREATE_STANDIN.format(sql.Identifier(table)))
    try:
        yield
    finally:
        with scratch_connection(scratch_db) as conn:
            # pi-lens-ignore: python-sql-injection
            conn.execute(DROP_SCHEMA.format(sql.Identifier(SCRATCH_SCHEMA)))


def children_of(scratch_db: Any, table: str) -> list[str]:
    with scratch_connection(scratch_db) as conn:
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
    return sorted(str(row[0]) for row in rows)


FRESH_CHILDREN = [
    "book_snapshot_index_2026_03_02",
    "book_snapshot_index_2026_03_03",
    "raw_segment_2026_03",
    "raw_segment_2026_04",
    "resolution_2026_03",
    "resolution_2026_04",
    "trade_2026_03_02",
    "trade_2026_03_03",
]


@pytest.mark.integration
@pytest.mark.postgres
def test_db_a_second_maintenance_run_creates_nothing(scratch_db: Any) -> None:
    """The second run in one window creates, drops and analyzes nothing."""
    with scratch_parents(scratch_db), scratch_connection(scratch_db) as conn:
        first = partition_maintenance(conn, now=date(2026, 3, 2))
        second = partition_maintenance(conn, now=date(2026, 3, 2))
        assert first.skipped is False
        assert sorted(first.created) == FRESH_CHILDREN
        assert first.analyzed == tuple(PARTITIONED)
        assert second.created == ()
        assert second.dropped == ()
        assert second.analyzed == ()
        assert children_of(scratch_db, "trade") == [
            "trade_2026_03_02",
            "trade_2026_03_03",
        ]
        assert children_of(scratch_db, "raw_segment") == [
            "raw_segment_2026_03",
            "raw_segment_2026_04",
        ]


@pytest.mark.integration
@pytest.mark.postgres
def test_db_a_childless_parent_rejects_an_insert_until_maintenance(
    scratch_db: Any,
) -> None:
    """A parent with no partition refuses the row (23514) until maintenance creates one."""
    with scratch_parents(scratch_db), scratch_connection(scratch_db) as conn:
        with pytest.raises(psycopg.Error) as rejected:
            conn.execute("INSERT INTO trade (dt) VALUES ('2026-03-02')")
        assert rejected.value.sqlstate == "23514"
        assert "no partition of relation" in str(rejected.value)
        conn.rollback()

        partition_maintenance(conn, now=date(2026, 3, 2))
        conn.execute("INSERT INTO trade (dt) VALUES ('2026-03-02')")
        conn.commit()
        row = conn.execute("SELECT count(*) FROM trade").fetchone()
        assert row is not None and row[0] == 1


@pytest.mark.integration
@pytest.mark.postgres
def test_db_the_child_ending_exactly_at_now_minus_retention_is_dropped(
    interval_of: Any, scratch_db: Any
) -> None:
    """A child whose upper bound is exactly `now - retention` is dropped, not kept."""
    interval_of("trade", Interval.DAILY, 3)
    with scratch_parents(scratch_db), scratch_connection(scratch_db) as conn:
        partition_maintenance(conn, now=date(2026, 3, 6))
        assert children_of(scratch_db, "trade") == [
            "trade_2026_03_06",
            "trade_2026_03_07",
        ]
        # now - 3 days = 2026-03-07, the upper bound of the 03-06 child.
        result = partition_maintenance(conn, now=date(2026, 3, 10))
        assert result.dropped == ("trade_2026_03_06",)
        assert children_of(scratch_db, "trade") == [
            "trade_2026_03_07",
            "trade_2026_03_08",
            "trade_2026_03_09",
            "trade_2026_03_10",
            "trade_2026_03_11",
        ]


# --- a hand-created child in the future must not push the window past today ----------------


def test_a_future_child_does_not_push_the_create_window_past_today() -> None:
    """Audit finding 1. Pre-fix the create span started at `min(starts)` alone, so one
    hand-created child in the FUTURE made the span start after today and the current
    partition was never created. Every `INSERT` for today then failed with "no partition of
    relation ... found for row" until the operator noticed.

    The pre-fix span is recomputed here rather than described, so this test also proves the
    bug it pins: `min({'2026-04-01'})` is past `next_start(2026-03-15)`, so the old loop
    produced an empty create list.
    """
    now = date(2026, 3, 15)
    existing = ["trade_2026_04_01"]

    window = plan_window("trade", now, existing)

    # The two partitions a run at 2026-03-15 must create: today's and tomorrow's.
    assert window.create == (date(2026, 3, 15), date(2026, 3, 16))
    assert window.drop == ()
    # The bug, executed: the pre-fix baseline was `min(starts)`, and it starts after `last`.
    pre_fix_baseline = min({date(2026, 4, 1)})
    pre_fix_last = next_start("trade", partition_start("trade", now))
    assert pre_fix_baseline > pre_fix_last, (
        "the future child no longer starts past the window, so this case no longer pins finding 1"
    )


def test_a_future_child_still_creates_only_the_current_periods_partitions() -> None:
    """The fix adds `period` to the baseline; it must not widen the span to `max(starts)`.

    Filling up to a child three months out would attach 90 partitions for days no run has
    reached, which is the opposite defect to the one the fix repairs.
    """
    now = date(2026, 3, 15)

    window = plan_window("trade", now, ["trade_2026_06_15"])

    assert window.create == (date(2026, 3, 15), date(2026, 3, 16))
    assert max(window.create) == next_start("trade", partition_start("trade", now))


def test_a_future_child_beside_an_old_one_does_not_move_the_start_rightwards() -> None:
    """The baseline is the minimum of the children *and* today: the old child still wins.

    This is the case the pre-fix code already handled (a gap refill), kept here so the fix
    cannot regress it while the future-child case above is made to pass.
    """
    now = date(2026, 3, 15)

    window = plan_window("raw_segment", now, ["raw_segment_2026_01", "raw_segment_2026_09"])

    assert window.create == (
        date(2026, 2, 1),
        date(2026, 3, 1),
        date(2026, 4, 1),
    )


def test_a_future_child_is_never_proposed_for_creation() -> None:
    """A child already attached is not in `create`, however far out it sits."""
    window = plan_window("trade", date(2026, 3, 15), ["trade_2026_04_01"])

    assert child_name("trade", date(2026, 4, 1)) not in {
        child_name("trade", start) for start in window.create
    }


# --- the retention setting named in the error must exist ----------------------------------


def test_a_short_retention_names_the_real_setting_for_book_snapshot_index(
    interval_of: Any,
) -> None:
    """Audit finding 10. The message used to build `RETENTION_DAYS_{table.upper()}`, which
    for `book_snapshot_index` named `RETENTION_DAYS_BOOK_SNAPSHOT_INDEX` -- a variable that
    does not exist. The real key is `RETENTION_DAYS_BOOK_INDEX`, so an operator following
    the message changed nothing and the run kept failing.
    """
    interval_of("book_snapshot_index", Interval.DAILY, 0)

    with pytest.raises(ValueError) as raised:
        plan_window("book_snapshot_index", date(2026, 3, 15), [])

    message = str(raised.value)
    assert "raise RETENTION_DAYS_BOOK_INDEX to at least 1" in message
    # The pre-fix name, executed, so this test proves the bug it pins.
    assert f"RETENTION_DAYS_{'book_snapshot_index'.upper()}" not in message


def test_a_short_retention_names_the_real_setting_for_trade(interval_of: Any) -> None:
    """The key `trade` already produced is unchanged by the fix."""
    interval_of("trade", Interval.DAILY, 0)

    with pytest.raises(ValueError) as raised:
        plan_window("trade", date(2026, 3, 15), [])

    assert "raise RETENTION_DAYS_TRADE to at least 1" in str(raised.value)


@pytest.mark.parametrize("table", ["book_snapshot_index", "trade"])
def test_every_retention_setting_in_the_message_is_a_real_settings_field(
    table: str, interval_of: Any
) -> None:
    """The stronger claim, read off the message: the key it names exists on `Settings`.

    `extra="forbid"` on `Settings` means a wrong env var name is a startup failure, so a
    message naming a key that is not a field sends the operator to a broken config. The key
    is parsed out of the message rather than imported from the module, so this cannot agree
    with the implementation by construction.
    """
    from pme.platform.settings import Settings

    interval_of(table, Interval.DAILY, 0)
    with pytest.raises(ValueError) as raised:
        plan_window(table, date(2026, 3, 15), [])

    named = re.findall(r"RETENTION_DAYS_[A-Z_]+", str(raised.value))
    assert named, f"the message names no retention setting: {raised.value}"
    for setting in named:
        assert setting.lower() in Settings.model_fields, (
            f"the message names {setting}, which is not a Settings field "
            f"({sorted(Settings.model_fields)})"
        )
