"""Kalshi's per-endpoint token table and the budget that spends from it.

Two venue facts drive the shape and neither is guessable from a path name:

* a request costs tokens, and `/markets/orderbooks` charges per member ticker as well
  (P6-D8). Charging a 100-ticker batch as one request under-throttles the path that runs
  during capture, and a 429 storm there opens a gap no backfill can close;
* `depth=0` means ALL levels, not zero levels, and the venue answers 400 outside
  `0..100`. Sharing the paging arithmetic would turn "everything" into "nothing", so
  `clamp_depth` refuses an out-of-range value instead of clamping it.

`Endpoint` is a plain frozen dataclass rather than a pydantic model: the client looks a
fact up, there is nothing to coerce, and a model would put import-time validation in the
way of a table edit.
"""

import asyncio
from dataclasses import dataclass
from typing import Protocol, Self

from pme.platform.clock import Clock

# P6-D7: the three lanes are shares of one tier, so each lane budget is derated to leave
# the account's own headroom for bursts. Applied here so an operator enters the true tier
# and no caller re-implements the 0.8.
DERATE = 0.8


@dataclass(frozen=True)
class Endpoint:
    """One Kalshi path's documented limits; a field is `None` when the fact does not apply."""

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
        """Tokens charged for one request carrying `n_items` members.

        An oversized batch is refused, not chunked: this project targets Python 3.11,
        which has no `itertools.batched`, and chunking a request belongs to the phase that
        owns multi-page ingestion.
        """
        if n_items < 1:
            raise ValueError(f"{self.name}: a request carries at least one item, got {n_items}")
        if self.max_tickers is not None and n_items > self.max_tickers:
            raise ValueError(
                f"{self.name}: at most {self.max_tickers} items per request, got {n_items}"
            )
        return self.cost_tokens * n_items if self.per_item else self.cost_tokens

    def clamp_limit(self, requested: int | None) -> int | None:
        """Page size to send: the venue default when unasked, else capped at `max_limit`."""
        if requested is None:
            return self.default_limit
        if requested < 1:
            raise ValueError(f"{self.name}: a page size of {requested} is not positive")
        if self.max_limit is None:
            return requested
        return min(requested, self.max_limit)

    def clamp_depth(self, requested: int) -> int:
        """Order-book depth, where `0` legitimately means every level."""
        if self.max_depth is None:
            raise ValueError(f"{self.name}: has no depth parameter")
        if not 0 <= requested <= self.max_depth:
            raise ValueError(
                f"{self.name}: depth must be 0 (all levels) to {self.max_depth}, got {requested}"
            )
        return requested


# Costs are evidence, not a guess, for the paths below: `GET /account/endpoint_costs` answered
# unauthenticated on 2026-12-09 with `default_cost: 10` and twenty non-default entries, none
# of them a market-data GET (captured in `tests/venues/kalshi/fixtures/endpoint_costs.json`).
# Still unverified: whether `/markets/orderbooks` charges per member item as well as per
# request - the payload prices a path, not a batch member. Flip condition: one captured
# response carrying an item count against its token balance.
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
    # `period_interval` is one of 1, 60 or 1440 minutes, so three values are legal.
    name="/series/{series_ticker}/markets/{ticker}/candlesticks",
    cost_tokens=10,
    max_periods=3,
)
SERIES = Endpoint(name="/series/{ticker}", cost_tokens=10)
EXCHANGE_STATUS = Endpoint(name="/exchange/status", cost_tokens=10)
ENDPOINT_COSTS = Endpoint(name="/account/endpoint_costs", cost_tokens=10)


class Budget(Protocol):
    """What the client needs from a rate limiter: permission to spend, or a wait."""

    async def acquire(self, endpoint: Endpoint, items: int = 1) -> None:
        """Return once `endpoint` may be called with `items` members; raises on a refusal."""
        ...


class InProcessBudget:
    """A token bucket sized in tokens per second, refilled from an injectable clock.

    Capacity and refill rate are the same number because a Kalshi tier *is* a rate: the
    bucket starts full so a cold process may burst, then admits at the tier and never
    above it.

    There is no lock: refill, check and spend run with no `await` between them, so no
    other task can interleave inside that window and the balance cannot go negative. The
    only suspension point is the wait itself.

    The arithmetic is float because a token rate is not money — this bucket is a limiter,
    not a ledger; the money rule covers `contracts` and `pricing` only.
    """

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
        """Budget for one lane, derated so the lanes together stay inside the tier."""
        capacity = int(tokens_per_s * DERATE)
        if capacity < 1:
            raise ValueError(
                f"a lane of {tokens_per_s} tokens/s derates to {capacity} tokens/s, "
                "which cannot admit one request"
            )
        return cls(capacity_tokens_per_s=capacity, clock=clock)

    async def acquire(self, endpoint: Endpoint, items: int = 1) -> None:
        """Spend the request's cost, waiting for the bucket when it is short.

        A request costing more than the whole bucket is refused rather than waited on: no
        amount of time can ever make it fit, so a wait there is a hang, and a per-item cost
        above capacity is a lane configuration bug.
        """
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
        """Top up for the elapsed monotonic seconds, never above capacity.

        The bucket is capped so an idle process cannot bank an unbounded burst and spend
        it in one go after a quiet period.
        """
        now = self._clock.monotonic_s()
        elapsed = now - self._last_refill_s
        if elapsed > 0:
            self._tokens = min(
                self.capacity_tokens_per_s,
                self._tokens + elapsed * self.capacity_tokens_per_s,
            )
            self._last_refill_s = now
