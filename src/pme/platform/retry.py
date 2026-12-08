"""Bounded retry with full jitter (anchor line 53: Kalshi's 429 carries no
Retry-After, so a policy that requires the header hangs).

`schedule` returns one delay per retry, so `len(schedule) == max_attempts - 1` and a
test can prove the attempt cap, the jitter spread and the header handling without
sleeping.
"""

import math
import random
from dataclasses import dataclass

# The longest a venue may ask this client to wait. A 429 carries no upper bound, so
# `Retry-After: 86400` would otherwise silence capture for a day per retry; above this
# ceiling the local jittered backoff takes over instead.
MAX_RETRY_AFTER_S = 300.0


def parse_retry_after(value: str | None) -> float | None:
    """Seconds from a Retry-After value, or None when absent or unparseable.

    A non-finite value (`inf`, `nan`) is treated as unparseable: returning it would
    hand the caller an unbounded sleep and turn a bounded policy into a hang. A finite
    value above `MAX_RETRY_AFTER_S` is clamped to it for the same reason: a venue bug
    must not be able to stop capture for longer than the ceiling.
    """
    if value is None:
        return None
    try:
        seconds = float(value.strip())
    except ValueError:
        return None
    if not math.isfinite(seconds):
        return None
    return min(max(0.0, seconds), MAX_RETRY_AFTER_S)


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 5
    base_delay_s: float = 0.5
    max_delay_s: float = 30.0

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if self.base_delay_s <= 0 or self.max_delay_s <= 0:
            raise ValueError("delays must be positive")

    def schedule(
        self, retry_after_s: float | None = None, rng: random.Random | None = None
    ) -> list[float]:
        """One delay per retry; retries stop at `max_attempts` total attempts.

        A server-provided Retry-After is honoured even above `max_delay_s`: retrying
        earlier than it asks is a rate-limit violation, not a speed-up. It is
        honoured at `0` too, which means retry now rather than after jitter.
        """
        source = rng or random
        delays: list[float] = []
        # Doubled in place, not `base * 2 ** (attempt - 1)`: the exponent form builds an int
        # first, so `max_attempts >= 1030` raised `OverflowError: int too large to convert to
        # float` before any delay was returned. `min` clamps the doubling at `max_delay_s`,
        # and an overflow to `inf` is clamped by the same call.
        ceiling = self.base_delay_s
        for _ in range(1, self.max_attempts):
            if retry_after_s is not None:
                delays.append(retry_after_s)
                continue
            delays.append(source.uniform(0.0, min(self.max_delay_s, ceiling)))
            ceiling *= 2.0
        return delays
