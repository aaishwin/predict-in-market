"""The injectable clock (audit finding 9; anchor line 164's age gate, line 168's regression).

`Clock`, `SystemClock` and `FakeClock` are named in the anchor plan, so they are kept as
scaffolding rather than deleted. Scaffolding without tests is a D-07 hazard: the age gate is
the only thing standing between a stale book and priced rungs, and a `FakeClock` that moves
one of its two readings and not the other would make that gate pass for the wrong reason.

Two behaviours are load-bearing and are the whole reason this file exists:

* wall and monotonic advance **together**, because `assemble_view` measures an age from
  `ts_exchange_ms` (wall) while a staleness machine measures elapsed time from
  `monotonic_s()` (monotonic). A clock that moved one only would let a test observe an age
  that never elapsed;
* `advance(-1)` raises. A monotonic clock cannot run backwards (anchor line 168: a clock
  regression is flagged, never corrected), so a test that could rewind one would be able to
  fabricate the regression the product is meant to detect.
"""

import time

import pytest

from pme.platform.clock import Clock, FakeClock, SystemClock


def _members(protocol: type) -> set[str]:
    """The public members a `Protocol` body declares.

    `__protocol_attrs__` only exists from 3.12 and this project targets 3.11, so the class
    body is read directly. Dunders and `_is_protocol` are the machinery, not members.
    """
    return {name for name in vars(protocol) if not name.startswith("_")}


def test_fake_clock_advances_wall_and_monotonic_together() -> None:
    """One `advance` moves both readings by the same amount.

    A clock that moved only `now` would report an age that never elapsed; one that moved
    only `monotonic` would report zero age forever and pass every freshness gate.
    """
    clock = FakeClock(now=1_700_000_000.0, monotonic=42.0)

    clock.advance(2.5)

    assert clock.now_s() == 1_700_000_002.5
    assert clock.monotonic_s() == 44.5
    assert clock.now_s() - 1_700_000_000.0 == clock.monotonic_s() - 42.0


def test_fake_clock_advance_by_zero_is_a_no_op() -> None:
    """Zero is a value, not an absence: `advance(0)` must not move either reading."""
    clock = FakeClock(now=5.0, monotonic=7.0)

    clock.advance(0)

    assert (clock.now_s(), clock.monotonic_s()) == (5.0, 7.0)


def test_fake_clock_refuses_to_move_backwards() -> None:
    """A negative advance raises `ValueError` and leaves both readings untouched."""
    clock = FakeClock(now=5.0, monotonic=7.0)

    with pytest.raises(ValueError, match="cannot move backwards"):
        clock.advance(-1)

    assert (clock.now_s(), clock.monotonic_s()) == (5.0, 7.0)


def test_system_clock_monotonic_never_decreases() -> None:
    """Two consecutive reads are non-decreasing; `time.monotonic()` is the oracle."""
    clock = SystemClock()

    first = clock.monotonic_s()
    second = clock.monotonic_s()

    assert second >= first
    # Bounded on both sides, so a stub returning a constant zero cannot pass: the value is
    # a real monotonic reading in seconds against the same source the implementation uses.
    assert first <= time.monotonic()
    assert first > 0.0


def test_system_clock_wall_reading_is_plausible_epoch_seconds() -> None:
    """`now_s` is epoch seconds, not monotonic seconds: the two origins differ."""
    clock = SystemClock()

    now = clock.now_s()

    assert abs(now - time.time()) < 60.0
    # 2020-01-01 in epoch seconds. A monotonic reading is seconds since boot and is far
    # below this on any host, so the assertion separates the two origins.
    assert now > 1_577_836_800.0


def test_fake_clock_satisfies_the_clock_protocol() -> None:
    """`Clock` is a `Protocol`, so this is the structural claim the type checker makes.

    Asserted at runtime so deleting one of the two readings, or renaming it, fails here
    instead of failing somewhere an age is silently `None`. `isinstance` is not available:
    `Clock` is not `@runtime_checkable`, so the members the protocol's own body declares are
    the oracle, read from `vars` rather than restated.
    """
    declared = _members(Clock)

    for implementation in (FakeClock(), SystemClock()):
        for name in declared:
            assert callable(getattr(implementation, name, None)), (
                f"{type(implementation).__name__} does not implement Clock.{name}"
            )


def test_the_protocol_names_the_two_readings_the_age_gate_uses() -> None:
    """One reading per question: wall for age, monotonic for elapsed. No third method."""
    assert _members(Clock) == {"now_s", "monotonic_s"}
