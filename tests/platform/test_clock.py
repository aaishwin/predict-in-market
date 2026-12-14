import time

import pytest

from pme.platform.clock import Clock, FakeClock, SystemClock


def _members(protocol: type) -> set[str]:
    return {name for name in vars(protocol) if not name.startswith("_")}


def test_fake_clock_advances_wall_and_monotonic_together() -> None:
    clock = FakeClock(now=1_700_000_000.0, monotonic=42.0)

    clock.advance(2.5)

    assert clock.now_s() == 1_700_000_002.5
    assert clock.monotonic_s() == 44.5
    assert clock.now_s() - 1_700_000_000.0 == clock.monotonic_s() - 42.0


def test_fake_clock_advance_by_zero_is_a_no_op() -> None:
    clock = FakeClock(now=5.0, monotonic=7.0)

    clock.advance(0)

    assert (clock.now_s(), clock.monotonic_s()) == (5.0, 7.0)


def test_fake_clock_refuses_to_move_backwards() -> None:
    clock = FakeClock(now=5.0, monotonic=7.0)

    with pytest.raises(ValueError, match="cannot move backwards"):
        clock.advance(-1)

    assert (clock.now_s(), clock.monotonic_s()) == (5.0, 7.0)


def test_system_clock_monotonic_never_decreases() -> None:
    clock = SystemClock()

    first = clock.monotonic_s()
    second = clock.monotonic_s()

    assert second >= first
    assert first <= time.monotonic()
    assert first > 0.0


def test_system_clock_wall_reading_is_plausible_epoch_seconds() -> None:
    clock = SystemClock()

    now = clock.now_s()

    assert abs(now - time.time()) < 60.0
    assert now > 1_577_836_800.0


def test_fake_clock_satisfies_the_clock_protocol() -> None:
    declared = _members(Clock)

    for implementation in (FakeClock(), SystemClock()):
        for name in declared:
            assert callable(getattr(implementation, name, None)), (
                f"{type(implementation).__name__} does not implement Clock.{name}"
            )


def test_the_protocol_names_the_two_readings_the_age_gate_uses() -> None:
    assert _members(Clock) == {"now_s", "monotonic_s"}
