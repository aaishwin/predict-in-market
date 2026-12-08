"""Duplicate outcome indices: same refusal, same words, linear cost (anchor lines 549, 567).

`MarketVersion.outcomes` is venue input, so both the duplicate detector's *answer* and its
*cost* are attacker-chosen. The detector moved from `indices.count(index)` per element to a
single `Counter` pass, which must change nothing a caller can observe:

- the same `ValidationError`, with the same message text and the same sorted, de-duplicated
  index list (anchor line 549: index uniqueness is a contract invariant);
- a clean market of any size still builds (anchor line 567: "validators too strict and
  rejecting real payloads");
- the cost grows linearly. Measured pre-fix: 1k = 8 ms, 2k = 26 ms, 4k = 102 ms, 8k = 399 ms
  -- four times the time per doubling. Post-fix, quadrupling the outcome count must cost
  well under 6x, which separates linear from quadratic on a loaded machine (the absolute
  numbers here are dominated by pydantic model construction, not by the check).
"""

import time
from typing import Any

import pytest
from pydantic import ValidationError

from pme.contracts.enums import Comparator, GroupRole
from pme.contracts.market import MarketVersion, Outcome

# Quadrupling `n` (2k -> 8k) must cost less than this multiple of the small run. The
# quadratic form was ~15x; the linear form measured 3.5-4.3x here.
MAX_SCALING_RATIO = 6.0
TIMED_SMALL = 2_000
TIMED_LARGE = 8_000


def _version(outcomes: tuple[Outcome, ...], **overrides: Any) -> MarketVersion:
    fields: dict[str, Any] = {
        "venue": "polymarket",
        "venue_market_id": "0xabc",
        "market_type": "binary",
        "group_role": GroupRole.WHOLE,
        "comparator": Comparator.GT,
        "threshold_micros": 4_500_000,
        "deadline_ms": 1_800_000_000_000,
        "time_basis": "instant",
        "tick_micros": 10_000,
        "outcomes": outcomes,
    }
    fields.update(overrides)
    return MarketVersion(**fields)


def _distinct(count: int) -> tuple[Outcome, ...]:
    return tuple(Outcome(index=index, label=f"o{index}") for index in range(count))


def _fastest(outcomes: tuple[Outcome, ...], *, rejected: bool = False) -> float:
    """Fastest of seven constructions, to take machine noise out of a ratio, not a pass.

    Seven rather than three because a full-suite run loads the machine enough that a single
    interrupted sample was the minimum once; the threshold stays where it is, so this is
    measurement hygiene and not a loosened bound.
    """

    def once() -> float:
        started = time.perf_counter()
        if rejected:
            with pytest.raises(ValidationError):
                _version(outcomes)
        else:
            _version(outcomes)
        return time.perf_counter() - started

    once()  # warm-up: first-call attribute lookup is not part of the cost under test
    return min(once() for _ in range(7))


# --- the answer is unchanged ------------------------------------------------------------


def test_a_clean_two_outcome_market_builds() -> None:
    """The common case: no duplicate, no raise, order preserved."""
    version = _version((Outcome(index=0, label="YES"), Outcome(index=1, label="NO")))

    assert [outcome.index for outcome in version.outcomes] == [0, 1]


def test_a_duplicate_index_message_is_unchanged() -> None:
    """Pinned text: the wording is the contract other suites match on."""
    with pytest.raises(ValidationError) as raised:
        _version((Outcome(index=0, label="YES"), Outcome(index=0, label="NO")))

    assert "outcome index appears more than once: [0]" in str(raised.value)


def test_duplicated_indices_are_reported_sorted_and_deduplicated() -> None:
    """Two bad indices, listed ascending; an index seen three times appears once."""
    outcomes = (
        Outcome(index=5, label="a"),
        Outcome(index=5, label="b"),
        Outcome(index=2, label="c"),
        Outcome(index=2, label="d"),
        Outcome(index=2, label="e"),
    )

    with pytest.raises(ValidationError) as raised:
        _version(outcomes)

    assert "outcome index appears more than once: [2, 5]" in str(raised.value)


def test_one_index_repeated_three_times_is_reported_once() -> None:
    outcomes = (
        Outcome(index=7, label="a"),
        Outcome(index=7, label="b"),
        Outcome(index=7, label="c"),
    )

    with pytest.raises(ValidationError) as raised:
        _version(outcomes)

    assert "outcome index appears more than once: [7]" in str(raised.value)


def test_a_duplicate_at_scale_is_still_refused() -> None:
    """A wide market is refused for the duplicate, not accepted because the list is long."""
    outcomes = (*_distinct(8_000), Outcome(index=7_777, label="dup"))

    with pytest.raises(ValidationError, match="outcome index appears more than once: \\[7777\\]"):
        _version(outcomes)


# --- the cost is linear ----------------------------------------------------------------


def test_duplicate_detection_scales_linearly() -> None:
    """Quadrupling the outcome count must not quadruple the *per-element* cost."""
    small = _fastest(_distinct(TIMED_SMALL))
    large = _fastest(_distinct(TIMED_LARGE))

    ratio = large / small

    assert ratio < MAX_SCALING_RATIO, (
        f"{TIMED_LARGE} outcomes took {large * 1000:.2f} ms against {small * 1000:.2f} ms "
        f"for {TIMED_SMALL} ({ratio:.1f}x for 4x the input)"
    )


def test_duplicate_detection_scales_linearly_on_the_rejecting_path() -> None:
    """The rejecting path is the one an attacker selects: it must be linear too."""
    duplicate = (Outcome(index=0, label="dup"),)
    small = _fastest((*_distinct(TIMED_SMALL), *duplicate), rejected=True)
    large = _fastest((*_distinct(TIMED_LARGE), *duplicate), rejected=True)

    assert small > 0.0, "timing resolution collapsed; the ratio would be meaningless"
    ratio = large / small

    assert ratio < MAX_SCALING_RATIO, (
        f"rejecting {TIMED_LARGE} outcomes took {large * 1000:.2f} ms against "
        f"{small * 1000:.2f} ms ({ratio:.1f}x for 4x the input)"
    )
