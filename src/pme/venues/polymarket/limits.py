import asyncio
from collections import deque
from dataclasses import dataclass
from typing import Protocol

from pme.platform.clock import Clock

WINDOW_S = 10.0

DERATE = 0.8

METHODS = frozenset({"GET", "POST"})

SURFACES = frozenset({"gamma", "clob", "data"})

POOL_CAPS: dict[str, int] = {
    "gamma": 4000,
    "gamma:listing": 900,
    "gamma:markets": 300,
    "gamma:events": 500,
    "clob": 9000,
    "clob:book": 1500,
    "clob:books": 500,
    "data": 800,
    "data:prices-history": 200,
}


def window_allowance(pool: str) -> int:
    try:
        cap = POOL_CAPS[pool]
    except KeyError as exc:
        raise ValueError(f"{pool!r} is not a pool in POOL_CAPS") from exc
    allowance = int(cap * DERATE)
    if allowance < 1:
        raise ValueError(f"{pool}: {cap} per window derates to {allowance}, which admits nothing")
    return allowance


@dataclass(frozen=True)
class Endpoint:
    name: str
    surface: str
    method: str
    pools: tuple[str, ...]
    max_ids: int | None = None
    max_limit: int | None = None

    def __post_init__(self) -> None:
        if not self.name.startswith("/"):
            raise ValueError(f"{self.name!r}: a route name is a path starting with '/'")
        if self.surface not in SURFACES:
            raise ValueError(f"{self.name}: {self.surface!r} is not a surface, one of {SURFACES}")
        if self.method not in METHODS:
            raise ValueError(f"{self.name}: {self.method!r} is not a method, one of {METHODS}")
        for ceiling in (self.max_ids, self.max_limit):
            if ceiling is not None and ceiling < 1:
                raise ValueError(f"{self.name}: {ceiling} is not a usable ceiling")
        if not self.pools:
            raise ValueError(f"{self.name}: charges no pool, so nothing would throttle it")
        if len(set(self.pools)) != len(self.pools):
            raise ValueError(f"{self.name}: repeats a pool in {self.pools}")
        for pool in self.pools:
            window_allowance(pool)

    def check_items(self, items: int) -> int:
        if isinstance(items, bool) or not isinstance(items, int) or items < 1:
            raise ValueError(f"{self.name}: a request carries at least one item, got {items!r}")
        if self.max_ids is not None and items > self.max_ids:
            raise ValueError(
                f"{self.name}: at most {self.max_ids} ids per request, got {items}; chunk it"
            )
        return items

    def clamp_limit(self, requested: int | None) -> int | None:
        if requested is None:
            return None
        if requested < 1:
            raise ValueError(f"{self.name}: a page size of {requested} is not positive")
        if self.max_limit is None:
            return requested
        return min(requested, self.max_limit)


GAMMA_MARKETS = Endpoint(
    name="/markets",
    surface="gamma",
    method="GET",
    max_limit=100,
    pools=("gamma", "gamma:listing", "gamma:markets"),
)
GAMMA_MARKETS_KEYSET = Endpoint(
    name="/markets/keyset",
    surface="gamma",
    method="GET",
    max_limit=100,
    pools=("gamma", "gamma:listing", "gamma:markets"),
)
GAMMA_MARKET = Endpoint(name="/markets/{id}", surface="gamma", method="GET", pools=("gamma",))
GAMMA_EVENTS = Endpoint(
    name="/events",
    surface="gamma",
    method="GET",
    max_limit=100,
    pools=("gamma", "gamma:listing", "gamma:events"),
)
GAMMA_EVENTS_KEYSET = Endpoint(
    name="/events/keyset",
    surface="gamma",
    method="GET",
    max_limit=100,
    pools=("gamma", "gamma:listing", "gamma:events"),
)
GAMMA_EVENT = Endpoint(name="/events/{id}", surface="gamma", method="GET", pools=("gamma",))

CLOB_BOOK = Endpoint(name="/book", surface="clob", method="GET", pools=("clob", "clob:book"))
CLOB_PRICE = Endpoint(name="/price", surface="clob", method="GET", pools=("clob", "clob:book"))
CLOB_BOOKS = Endpoint(
    name="/books",
    surface="clob",
    method="POST",
    max_ids=500,
    pools=("clob", "clob:books"),
)

DATA_TOKENS = Endpoint(name="/v2/tokens", surface="data", method="GET", pools=("data",))
DATA_RESOLUTIONS = Endpoint(name="/v2/resolutions", surface="data", method="GET", pools=("data",))
DATA_PRICES_HISTORY = Endpoint(
    name="/v2/prices-history",
    surface="data",
    method="GET",
    pools=("data", "data:prices-history"),
)


class Budget(Protocol):
    async def acquire(self, endpoint: Endpoint, items: int = 1) -> None: ...


class InProcessBudget:
    def __init__(self, *, clock: Clock) -> None:
        self._clock = clock
        self._charges: dict[str, deque[float]] = {}

    def wait_s(self, endpoint: Endpoint, items: int = 1) -> float:
        endpoint.check_items(items)
        now = self._clock.monotonic_s()
        return max(self._pool_wait_s(pool, now) for pool in endpoint.pools)

    def charged(self, pool: str) -> int:
        return len(self._live_charges(pool, self._clock.monotonic_s()))

    async def acquire(self, endpoint: Endpoint, items: int = 1) -> None:
        while True:
            wait = self.wait_s(endpoint, items)
            if wait <= 0.0:
                break
            await asyncio.sleep(wait)
        now = self._clock.monotonic_s()
        for pool in endpoint.pools:
            self._charges.setdefault(pool, deque()).append(now)

    def _live_charges(self, pool: str, now: float) -> deque[float]:
        stamps = self._charges.setdefault(pool, deque())
        cutoff = now - WINDOW_S
        while stamps and stamps[0] <= cutoff:
            stamps.popleft()
        return stamps

    def _pool_wait_s(self, pool: str, now: float) -> float:
        stamps = self._live_charges(pool, now)
        if len(stamps) < window_allowance(pool):
            return 0.0
        return stamps[0] + WINDOW_S - now
