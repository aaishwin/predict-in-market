"""`RetryPolicy.schedule` is value-identical to the closed-form ceiling (anchor line 53).

Kalshi's 429 carries no `Retry-After`, so the local jittered backoff is the only bound on
capture latency. The schedule now doubles a running `ceiling` instead of evaluating
`base_delay_s * 2 ** (attempt - 1)`, which built an int first and raised `OverflowError`
for `max_attempts >= 1030`.

Changing the arithmetic is only safe if it changes nothing else: same delay values for the
same seed, same RNG consumption, same attempt count, same `Retry-After` handling. The
reference below is a local re-implementation of the old formula, so a difference between it
and `schedule()` is a behaviour change, not a fixture artefact.
"""

import random

import pytest

from pme.platform.retry import RetryPolicy

SEEDS = [0, 1, 7, 42, 2024]


def _reference_schedule(
    policy: RetryPolicy, rng: random.Random, retry_after_s: float | None = None
) -> list[float]:
    """The pre-fix expression, kept here as the oracle: `base * 2 ** (attempt - 1)`."""
    delays: list[float] = []
    for attempt in range(1, policy.max_attempts):
        if retry_after_s is not None:
            delays.append(retry_after_s)
            continue
        ceiling = min(policy.max_delay_s, policy.base_delay_s * 2 ** (attempt - 1))
        delays.append(rng.uniform(0.0, ceiling))
    return delays


@pytest.mark.parametrize("seed", SEEDS)
@pytest.mark.parametrize("max_attempts", list(range(1, 13)))
@pytest.mark.parametrize(
    ("base_delay_s", "max_delay_s"),
    [
        (0.5, 30.0),  # the default
        (0.07, 3.0),  # a non-binary-exact base
        (2.5, 2.5),  # base == max: the ceiling is reached on attempt 1
        (0.1, 0.1),  # base == max, common factor
        (5.0, 1.0),  # base > max: the ceiling is clamped from the first delay
        (1e-9, 1e9),  # a tiny base that never reaches the ceiling
    ],
)
def test_the_schedule_is_value_identical_to_the_old_formula(
    seed: int, max_attempts: int, base_delay_s: float, max_delay_s: float
) -> None:
    policy = RetryPolicy(
        max_attempts=max_attempts, base_delay_s=base_delay_s, max_delay_s=max_delay_s
    )

    got = policy.schedule(rng=random.Random(seed))
    want = _reference_schedule(policy, random.Random(seed))

    assert got == want, (
        f"seed={seed} max_attempts={max_attempts} base={base_delay_s} max={max_delay_s}: "
        f"{got} != {want}"
    )


@pytest.mark.parametrize("max_attempts", [1, 2, 5, 12, 40])
@pytest.mark.parametrize("seed", SEEDS)
def test_one_delay_per_retry(max_attempts: int, seed: int) -> None:
    """`len(schedule) == max_attempts - 1`: the cap is on total attempts, not retries."""
    delays = RetryPolicy(max_attempts=max_attempts).schedule(rng=random.Random(seed))

    assert len(delays) == max_attempts - 1


@pytest.mark.parametrize("max_attempts", [12, 1030, 2000])
def test_a_long_schedule_does_not_overflow(max_attempts: int) -> None:
    """Pre-fix `max_attempts=1030` raised `OverflowError: int too large to convert to float`."""
    policy = RetryPolicy(max_attempts=max_attempts)

    delays = policy.schedule(rng=random.Random(42))

    assert len(delays) == max_attempts - 1
    assert all(delay <= policy.max_delay_s for delay in delays)
    assert all(delay >= 0.0 for delay in delays)


def test_the_ceiling_really_is_reached_in_a_long_schedule() -> None:
    """A clamped ceiling must still produce delays up to `max_delay_s`, not tiny ones."""
    policy = RetryPolicy(max_attempts=1030, base_delay_s=0.5, max_delay_s=30.0)

    delays = policy.schedule(rng=random.Random(3))

    assert max(delays) > 25.0, max(delays)


@pytest.mark.parametrize("retry_after_s", [0.0, 0.5, 2.5, 7.5, 300.0])
@pytest.mark.parametrize("max_attempts", [2, 5, 40])
def test_retry_after_is_returned_verbatim_for_every_attempt(
    retry_after_s: float, max_attempts: int
) -> None:
    """A server value is honoured exactly, including `0`, which means retry now."""
    delays = RetryPolicy(max_attempts=max_attempts).schedule(retry_after_s=retry_after_s)

    assert delays == [retry_after_s] * (max_attempts - 1)


def test_retry_after_above_the_local_ceiling_is_still_honoured() -> None:
    """Retrying earlier than the server asked is a rate-limit violation, not a speed-up."""
    policy = RetryPolicy(max_attempts=4, base_delay_s=0.5, max_delay_s=1.0)

    assert policy.schedule(retry_after_s=7.5) == [7.5, 7.5, 7.5]


def test_base_above_max_behaves_as_before() -> None:
    """`base_delay_s > max_delay_s` clamps on the first delay and stays clamped."""
    policy = RetryPolicy(max_attempts=6, base_delay_s=5.0, max_delay_s=1.0)

    delays = policy.schedule(rng=random.Random(11))

    assert len(delays) == 5
    assert all(0.0 <= delay <= 1.0 for delay in delays), delays
    assert delays == _reference_schedule(policy, random.Random(11))
