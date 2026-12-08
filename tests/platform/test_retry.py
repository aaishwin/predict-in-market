"""Bounded retry with full jitter (anchor line 53, plan task 7).

Kalshi's 429 carries no `Retry-After`, so a policy that waits for the header hangs.
`schedule()` returns one delay per retry, so the attempt cap, the jitter spread and
the header handling are all proved without sleeping.
"""

import random

import pytest

from pme.platform.retry import MAX_RETRY_AFTER_S, RetryPolicy, parse_retry_after


def test_default_policy_schedules_one_delay_per_retry() -> None:
    assert RetryPolicy().max_attempts == 5
    assert len(RetryPolicy().schedule()) == 4


def test_single_attempt_schedules_nothing() -> None:
    assert RetryPolicy(max_attempts=1).schedule() == []


@pytest.mark.parametrize("attempt", [1, 2, 3, 4, 7])
def test_delays_stay_inside_the_exponential_ceiling(attempt: int) -> None:
    policy = RetryPolicy(max_attempts=8)
    ceiling = min(policy.max_delay_s, policy.base_delay_s * 2 ** (attempt - 1))

    delays = policy.schedule(rng=random.Random(attempt))

    assert 0.0 <= delays[attempt - 1] <= ceiling


def test_seeded_schedules_are_reproducible() -> None:
    policy = RetryPolicy(max_attempts=8)

    first = policy.schedule(rng=random.Random(42))
    second = policy.schedule(rng=random.Random(42))
    other = policy.schedule(rng=random.Random(7))

    assert first == second
    assert first != other


def test_jitter_actually_spreads() -> None:
    delays = RetryPolicy(max_attempts=8).schedule(rng=random.Random(42))

    assert len(set(delays)) > 1


def test_retry_after_is_honoured_above_the_local_ceiling() -> None:
    policy = RetryPolicy(max_attempts=4, base_delay_s=0.5, max_delay_s=1.0)

    assert policy.schedule(retry_after_s=7.5) == [7.5, 7.5, 7.5]


def test_a_zero_retry_after_means_retry_now_not_jitter() -> None:
    """A server that says `Retry-After: 0` asked for an immediate retry.

    Zero is a value, not an absence: `retry_after_s or jitter` would read `0.0` as
    falsy and wait out the backoff the server explicitly waived.
    """
    policy = RetryPolicy(max_attempts=4)

    assert policy.schedule(retry_after_s=0.0) == [0.0, 0.0, 0.0]


def test_a_positive_retry_after_is_repeated_for_every_retry() -> None:
    policy = RetryPolicy(max_attempts=4)

    assert policy.schedule(retry_after_s=2.5) == [2.5, 2.5, 2.5]


def test_a_seeded_jitter_schedule_is_reproducible_and_non_zero() -> None:
    """Without a header the policy jitters, and a seeded run replays exactly."""
    policy = RetryPolicy(max_attempts=4)

    first = policy.schedule(retry_after_s=None, rng=random.Random(7))
    second = policy.schedule(retry_after_s=None, rng=random.Random(7))

    assert first == second
    assert len(first) == 3
    assert all(delay > 0.0 for delay in first), first


def test_delay_for_is_gone_because_it_duplicated_schedule() -> None:
    """One scheduler, one RNG. A second entry point with its own RNG cannot be seeded."""
    assert not hasattr(RetryPolicy, "delay_for")


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, None),
        ("3", 3.0),
        (" 3 ", 3.0),
        ("Wed, 21 Oct 2015 07:28:00 GMT", None),
        ("garbage", None),
        ("-2", 0.0),
        # A non-finite header would hand the caller an unbounded sleep.
        ("inf", None),
        ("-inf", None),
        ("nan", None),
        ("1e1000", None),
    ],
)
def test_parse_retry_after(raw: str | None, expected: float | None) -> None:
    assert parse_retry_after(raw) == expected


def test_429_without_retry_after_still_retries() -> None:
    delays = RetryPolicy().schedule(parse_retry_after(None))

    assert delays
    assert len(delays) == 4


def test_a_non_finite_retry_after_falls_back_to_jitter() -> None:
    """Bounded means bounded: an `inf` header must not become an infinite sleep."""
    policy = RetryPolicy(max_attempts=4)

    delays = policy.schedule(parse_retry_after("inf"))

    assert delays
    assert all(delay <= policy.max_delay_s for delay in delays)


# --- the header is clamped, not trusted (audit finding 3) --------------------------------
# A 429 carries no upper bound. `Retry-After: 86400` used to mean four sleeps of a day each,
# so one venue bug silenced capture for four days and the cost was paid in missing frames,
# which are the irreplaceable asset (D-04).


def test_the_ceiling_is_300_seconds() -> None:
    """The constant itself, pinned: a silent change to it is a change to the capture budget."""
    assert MAX_RETRY_AFTER_S == 300.0


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("86400", 300.0),
        ("1e9", 300.0),
        ("300", 300.0),
        ("300.5", 300.0),
        ("299.9", 299.9),
        ("-2", 0.0),
        ("inf", None),
    ],
)
def test_parse_retry_after_is_clamped_to_the_ceiling(raw: str, expected: float | None) -> None:
    """Above `MAX_RETRY_AFTER_S` the value is clamped, never passed through.

    `inf` is still `None` -- unparseable, so the jittered backoff applies -- because a
    clamp of `inf` would mean a full 300 s wait on a header no venue meant to send.
    """
    assert parse_retry_after(raw) == expected


def test_a_clamped_retry_after_cannot_sleep_more_than_the_ceiling_per_retry() -> None:
    """The clamp survives the policy: one day per retry becomes at most 300 s per retry."""
    policy = RetryPolicy(max_attempts=5)

    delays = policy.schedule(retry_after_s=parse_retry_after("86400"))

    assert len(delays) == 4
    assert max(delays) <= MAX_RETRY_AFTER_S
    assert sum(delays) <= MAX_RETRY_AFTER_S * policy.max_attempts


def test_a_huge_header_costs_a_bounded_capture_outage() -> None:
    """The defect's cost, executed: pre-fix `86400` gave four days of silence in total."""
    policy = RetryPolicy()
    clamped = sum(policy.schedule(retry_after_s=parse_retry_after("86400")))
    pre_fix = sum(policy.schedule(retry_after_s=float("86400")))

    assert clamped <= 1_200.0
    assert pre_fix == 345_600.0, "the pre-fix total is what the ceiling exists to prevent"


@pytest.mark.parametrize(
    "build",
    [
        lambda: RetryPolicy(max_attempts=0),
        lambda: RetryPolicy(base_delay_s=0),
    ],
)
def test_invalid_policies_are_rejected(build: object) -> None:
    with pytest.raises(ValueError):
        build()  # type: ignore[operator]
