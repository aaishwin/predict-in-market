import time
from collections import Counter
from typing import Any

from test_market_duplicate_index_scale import MAX_SCALING_RATIO

SMALL = 500
LARGE = 2_000
SAMPLES = 3


def fastest(fn: Any, n: int) -> float:
    def once() -> float:
        started = time.perf_counter()
        fn(n)
        return time.perf_counter() - started

    once()
    return min(once() for _ in range(SAMPLES))


def linear(n: int) -> dict[int, int]:
    return Counter(range(n))


def quadratic(n: int) -> int:
    indices = list(range(n))
    return sum(indices.count(index) for index in indices)


def ratio(fn: Any) -> float:
    return fastest(fn, LARGE) / fastest(fn, SMALL)


def test_the_quadratic_form_crosses_the_bound() -> None:
    measured = ratio(quadratic)

    assert measured > MAX_SCALING_RATIO, (
        f"a quadratic detector measured {measured:.1f}x (bound {MAX_SCALING_RATIO})"
    )


def test_the_linear_form_stays_under_the_bound() -> None:
    measured = ratio(linear)

    assert measured < MAX_SCALING_RATIO, (
        f"a linear detector measured {measured:.1f}x (bound {MAX_SCALING_RATIO})"
    )


def test_the_bound_is_six() -> None:
    assert MAX_SCALING_RATIO == 6.0
