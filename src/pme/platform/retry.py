import math
import random
from dataclasses import dataclass

MAX_RETRY_AFTER_S = 300.0


def parse_retry_after(value: str | None) -> float | None:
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
        source = rng or random
        delays: list[float] = []
        ceiling = self.base_delay_s
        for _ in range(1, self.max_attempts):
            if retry_after_s is not None:
                delays.append(retry_after_s)
                continue
            delays.append(source.uniform(0.0, min(self.max_delay_s, ceiling)))
            ceiling *= 2.0
        return delays
