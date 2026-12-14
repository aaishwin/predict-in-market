import time
from collections import Counter
from typing import Any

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
    return Counter(range(n))


def _quadratic(n: int) -> int:
    indices = list(range(n))
    return sum(indices.count(index) for index in indices)


def _ratio(fn: Any) -> float:
    return _fastest(fn, LARGE) / _fastest(fn, SMALL)


def test_the_quadratic_form_crosses_the_bound() -> None:
    ratio = _ratio(_quadratic)

    assert ratio > MAX_SCALING_RATIO, (
        f"a quadratic detector measured {ratio:.1f}x (bound {MAX_SCALING_RATIO})"
    )


def test_the_linear_form_stays_under_the_bound() -> None:
    ratio = _ratio(_linear)

    assert ratio < MAX_SCALING_RATIO, (
        f"a linear detector measured {ratio:.1f}x (bound {MAX_SCALING_RATIO})"
    )


def test_the_bound_is_six() -> None:
    assert MAX_SCALING_RATIO == 6.0
