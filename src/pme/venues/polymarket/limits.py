import asyncio
from collections import deque
from dataclasses import dataclass

from pme.platform.clock import Clock
from pme.platform.limits import Budget as Budget
from pme.platform.limits import check_caps, page_limit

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
        check_caps(self.name, self.max_ids, self.max_limit)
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
        return page_limit(self.name, requested, None, self.max_limit)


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
CLOB_BOOKS = Endpoint("/books", "clob", "POST", ("clob", "clob:books"), max_ids=500)

DATA_TOKENS = Endpoint(name="/v2/tokens", surface="data", method="GET", pools=("data",))
DATA_RESOLUTIONS = Endpoint(name="/v2/resolutions", surface="data", method="GET", pools=("data",))
DATA_PRICES_HISTORY = Endpoint("/v2/prices-history", "data", "GET", ("data", "data:prices-history"))


class InProcessBudget:
    def __init__(self, *, clock: Clock) -> None:
        self._clock = clock
        self._charges: dict[str, deque[float]] = {}

    def wait_s(self, endpoint: Endpoint, items: int = 1) -> float:
        endpoint.check_items(items)
        now = self._clock.monotonic_s()
        return max(self.pool_wait_s(pool, now) for pool in endpoint.pools)

    def charged(self, pool: str) -> int:
        return len(self.live_charges(pool, self._clock.monotonic_s()))

    async def acquire(self, endpoint: Endpoint, items: int = 1) -> None:
        while (wait := self.wait_s(endpoint, items)) > 0.0:
            await asyncio.sleep(wait)
        now = self._clock.monotonic_s()
        for pool in endpoint.pools:
            self._charges.setdefault(pool, deque()).append(now)

    def live_charges(self, pool: str, now: float) -> deque[float]:
        stamps = self._charges.setdefault(pool, deque())
        while stamps and stamps[0] <= now - WINDOW_S:
            stamps.popleft()
        return stamps

    def pool_wait_s(self, pool: str, now: float) -> float:
        stamps = self.live_charges(pool, now)
        return 0.0 if len(stamps) < window_allowance(pool) else stamps[0] + WINDOW_S - now
