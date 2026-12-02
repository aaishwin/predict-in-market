"""Bounded retry with full jitter (anchor line 53: Kalshi's 429 carries no
Retry-After, so a policy that requires the header hangs).

`schedule` returns one delay per retry, so `len(schedule) == max_attempts - 1` and a
test can prove the attempt cap, the jitter spread and the header handling without
sleeping.
"""



import math
import random
from dataclasses import dataclass


def parse_retry_after(value: str | None) -> float | None:
    """Seconds from a Retry-After value, or None when absent or unparseable.

    A non-finite value (`inf`, `nan`) is treated as unparseable: returning it would
    hand the caller an unbounded sleep and turn a bounded policy into a hang.
    """
    if value is None:
        return None
    try:
        seconds = float(value.strip())
    except ValueError:
        return None
    if not math.isfinite(seconds):
        return None
    return max(0.0, seconds)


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

    def delay_for(self, attempt: int, retry_after_s: float | None = None) -> float:
        """Delay before retry number `attempt` (1-based).

        A server-provided Retry-After is honoured even above `max_delay_s`: retrying
        earlier than it asks is a rate-limit violation, not a speed-up.
        """
        if attempt < 1:
            raise ValueError("attempt is 1-based")
        if retry_after_s:
            return retry_after_s
        ceiling:float = min(self.max_delay_s, self.base_delay_s * 2 ** (attempt - 1))
        return random.uniform(0.0, ceiling)

    def schedule(
        self, retry_after_s: float | None = None, rng: random.Random | None = None
    ) -> list[float]:
        """One delay per retry; retries stop at `max_attempts` total attempts."""
        source = rng or random
        delays: list[float] = []
        for attempt in range(1, self.max_attempts):
            if retry_after_s:
                delays.append(retry_after_s)
                continue
            ceiling:float = min(self.max_delay_s, self.base_delay_s * 2 ** (attempt - 1))
            delays.append(source.uniform(0.0, ceiling))
        return delays
