import asyncio
from dataclasses import dataclass
from typing import Protocol, Self

from pme.platform.clock import Clock

DERATE = 0.8


@dataclass(frozen=True)
class Endpoint:
    name: str
    max_limit: int | None = None
    default_limit: int | None = None
    paginated: bool = False
    cost_tokens: int = 10
    per_item: bool = False
    max_depth: int | None = None
    max_tickers: int | None = None
    max_periods: int | None = None

    def __post_init__(self) -> None:
        if self.cost_tokens < 1:
            raise ValueError(f"{self.name}: a request cannot cost {self.cost_tokens} tokens")
        for ceiling in (self.max_limit, self.default_limit, self.max_depth, self.max_tickers):
            if ceiling is not None and ceiling < 1:
                raise ValueError(f"{self.name}: {ceiling} is not a usable ceiling")
        if self.max_periods is not None and self.max_periods < 0:
            raise ValueError(f"{self.name}: {self.max_periods} is not a usable ceiling")
        if (
            self.max_limit is not None
            and self.default_limit is not None
            and self.default_limit > self.max_limit
        ):
            raise ValueError(
                f"{self.name}: default_limit {self.default_limit} exceeds max_limit "
                f"{self.max_limit}"
            )
        if self.per_item and self.max_tickers is None:
            raise ValueError(f"{self.name}: a per-item cost needs a max_tickers ceiling")

    def cost(self, n_items: int = 1) -> int:
        if n_items < 1:
            raise ValueError(f"{self.name}: a request carries at least one item, got {n_items}")
        if self.max_tickers is not None and n_items > self.max_tickers:
            raise ValueError(
                f"{self.name}: at most {self.max_tickers} items per request, got {n_items}"
            )
        return self.cost_tokens * n_items if self.per_item else self.cost_tokens

    def clamp_limit(self, requested: int | None) -> int | None:
        if requested is None:
            return self.default_limit
        if requested < 1:
            raise ValueError(f"{self.name}: a page size of {requested} is not positive")
        if self.max_limit is None:
            return requested
        return min(requested, self.max_limit)

    def clamp_depth(self, requested: int) -> int:
        if self.max_depth is None:
            raise ValueError(f"{self.name}: has no depth parameter")
        if not 0 <= requested <= self.max_depth:
            raise ValueError(
                f"{self.name}: depth must be 0 (all levels) to {self.max_depth}, got {requested}"
            )
        return requested


MARKETS = Endpoint(
    name="/markets", max_limit=1000, default_limit=100, paginated=True, cost_tokens=10
)
MARKET_ORDERBOOK = Endpoint(name="/markets/{ticker}/orderbook", cost_tokens=10, max_depth=100)
MARKET_ORDERBOOKS = Endpoint(
    name="/markets/orderbooks",
    cost_tokens=10,
    per_item=True,
    max_depth=100,
    max_tickers=100,
)
EVENTS = Endpoint(name="/events", max_limit=200, default_limit=100, paginated=True, cost_tokens=10)
EVENT = Endpoint(name="/events/{ticker}", cost_tokens=10)
TRADES = Endpoint(
    name="/markets/trades", max_limit=1000, default_limit=100, paginated=True, cost_tokens=10
)
CANDLESTICKS = Endpoint(
    name="/series/{series_ticker}/markets/{ticker}/candlesticks",
    cost_tokens=10,
    max_periods=3,
)
SERIES = Endpoint(name="/series/{ticker}", cost_tokens=10)
EXCHANGE_STATUS = Endpoint(name="/exchange/status", cost_tokens=10)
ENDPOINT_COSTS = Endpoint(name="/account/endpoint_costs", cost_tokens=10)


class Budget(Protocol):
    async def acquire(self, endpoint: Endpoint, items: int = 1) -> None: ...


class InProcessBudget:
    def __init__(self, *, capacity_tokens_per_s: int, clock: Clock) -> None:
        if capacity_tokens_per_s < 1:
            raise ValueError(
                f"a budget of {capacity_tokens_per_s} tokens/s cannot admit one request"
            )
        self.capacity_tokens_per_s = float(capacity_tokens_per_s)
        self._clock = clock
        self._tokens = float(capacity_tokens_per_s)
        self._last_refill_s = clock.monotonic_s()

    @classmethod
    def for_lane(cls, tokens_per_s: int, clock: Clock) -> Self:
        capacity = int(tokens_per_s * DERATE)
        if capacity < 1:
            raise ValueError(
                f"a lane of {tokens_per_s} tokens/s derates to {capacity} tokens/s, "
                "which cannot admit one request"
            )
        return cls(capacity_tokens_per_s=capacity, clock=clock)

    async def acquire(self, endpoint: Endpoint, items: int = 1) -> None:
        required = float(endpoint.cost(items))
        if required > self.capacity_tokens_per_s:
            raise ValueError(
                f"{endpoint.name}: one request costs {required:g} tokens over a capacity of "
                f"{self.capacity_tokens_per_s:g} tokens/s"
            )
        while True:
            self._refill()
            if self._tokens >= required:
                self._tokens -= required
                return
            await asyncio.sleep((required - self._tokens) / self.capacity_tokens_per_s)

    def _refill(self) -> None:
        now = self._clock.monotonic_s()
        elapsed = now - self._last_refill_s
        if elapsed > 0:
            self._tokens = min(
                self.capacity_tokens_per_s,
                self._tokens + elapsed * self.capacity_tokens_per_s,
            )
            self._last_refill_s = now
