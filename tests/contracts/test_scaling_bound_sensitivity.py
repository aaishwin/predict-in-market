"""Does `MAX_SCALING_RATIO = 6.0` separate a linear detector from a quadratic one?

The two timing tests in `test_market_duplicate_index_scale.py` only mean something if the ratio
they compute crosses the bound for the quadratic form and stays under it for the linear form. A
timing test that passes for *any* implementation is not evidence, so the threshold is validated
here against the two algorithms it is meant to tell apart -- at 1/4 the size of the timed cases,
to keep the cost of this check down.

The bound is imported from that module rather than restated, so a change to it changes what this
file asserts too.
"""

import time
from collections import Counter
from typing import Any

# Imported by module name, not as `tests.contracts....`: there is no `tests/__init__.py`, and
# pytest's default prepend import mode puts this directory on `sys.path`. The package-qualified
# form raised ModuleNotFoundError at collection, which aborted the whole suite.
from test_market_duplicate_index_scale import MAX_SCALING_RATIO

SMALL = 500
LARGE = 2_000
SAMPLES = 3


def _fastest(fn: Any, n: int) -> float:
    def once() -> float:
        started = time.perf_counter()
        fn(n)
        return time.perf_counter() - started

    once()
    return min(once() for _ in range(SAMPLES))


def _linear(n: int) -> dict[int, int]:
    """One pass, as `Counter(indices)` is: what the fixed detector does."""
    return Counter(range(n))


def _quadratic(n: int) -> int:
    """One pass per element, as `indices.count(index)` per element was."""
    indices = list(range(n))
    return sum(indices.count(index) for index in indices)


def _ratio(fn: Any) -> float:
    return _fastest(fn, LARGE) / _fastest(fn, SMALL)


def test_the_quadratic_form_crosses_the_bound() -> None:
    """The defect this threshold exists to catch: 4x the input, ~16x the time."""
    ratio = _ratio(_quadratic)

    assert ratio > MAX_SCALING_RATIO, (
        f"a quadratic detector measured {ratio:.1f}x (bound {MAX_SCALING_RATIO})"
    )


def test_the_linear_form_stays_under_the_bound() -> None:
    """And the fix is not refused by it: 4x the input, ~4x the time."""
    ratio = _ratio(_linear)

    assert ratio < MAX_SCALING_RATIO, (
        f"a linear detector measured {ratio:.1f}x (bound {MAX_SCALING_RATIO})"
    )


def test_the_bound_is_six() -> None:
    """Pinned, because every judgement above is relative to it."""
    assert MAX_SCALING_RATIO == 6.0
