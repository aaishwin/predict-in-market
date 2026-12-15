import math
import random
from dataclasses import dataclass

MAX_RETRY_AFTER_S = 300.0


def parse_retry_after(value: str | None) -> float | None:
    try:
        seconds = float((value or "").strip())
    except ValueError:
        return None
    return min(max(0.0, seconds), MAX_RETRY_AFTER_S) if math.isfinite(seconds) else None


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
        if retry_after_s is not None:
            return [retry_after_s] * (self.max_attempts - 1)
        source = rng or random
        # 2 ** 1023 is the largest float-safe power of two; past it the delay is max_delay_s
        return [
            source.uniform(0.0, min(self.max_delay_s, self.base_delay_s * 2 ** min(n, 1023)))
            for n in range(self.max_attempts - 1)
        ]
