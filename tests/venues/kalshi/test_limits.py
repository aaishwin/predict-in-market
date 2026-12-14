"""The Kalshi endpoint table and the token budget (P6-D6, P6-D7, P6-D8).

pytest-asyncio is not a dependency, so every async case runs through `asyncio.run`.
`FakeClock` gives the bucket its elapsed seconds, which makes the refill arithmetic exact
instead of timing-dependent.

A wait is asserted with `asyncio.wait_for` and a short real timeout: `FakeClock` only
moves when a test moves it, so an un-awaited-for `acquire` on an empty bucket would spin
forever. The timeout proves the bucket refuses to return without tokens, which is the
whole contract.
"""

import asyncio

import pytest

from pme.platform.clock import FakeClock
from pme.venues.kalshi.limits import (
    CANDLESTICKS,
    ENDPOINT_COSTS,
    EVENT,
    EVENTS,
    EXCHANGE_STATUS,
    MARKET_ORDERBOOK,
    MARKET_ORDERBOOKS,
    MARKETS,
    SERIES,
    TRADES,
    Endpoint,
    InProcessBudget,
)

# Longer than one refill tick at these capacities, short enough that a suite of them is free.
HANG_BOUND_S = 0.01


def test_a_batch_is_charged_per_member_while_a_page_is_charged_once() -> None:
    """P6-D8: 100 tickers in one request cost 100 single-book reads, a page costs one."""
    assert MARKET_ORDERBOOKS.cost(100) == 100 * MARKET_ORDERBOOK.cost(1)
    assert MARKETS.cost(1) == MARKETS.cost(100) == 10


def test_an_oversized_batch_is_refused_not_chunked() -> None:
    """Chunking belongs to the phase that bumps the Python floor; Phase 6 refuses."""
    with pytest.raises(ValueError, match="100"):
        MARKET_ORDERBOOKS.cost(101)


def test_depth_zero_means_every_level_and_survives_clamping() -> None:
    """A clamp that maps 0 to a positive depth would silently truncate the book."""
    assert MARKET_ORDERBOOK.clamp_depth(0) == 0
    assert MARKET_ORDERBOOK.clamp_depth(100) == 100
    with pytest.raises(ValueError, match="100"):
        MARKET_ORDERBOOK.clamp_depth(101)


def test_page_size_defaults_then_clamps_at_the_documented_ceiling() -> None:
    """A caller asking for more than the page ceiling gets the ceiling, not an error."""
    assert MARKETS.clamp_limit(None) == 100
    assert MARKETS.clamp_limit(5000) == 1000
    with pytest.raises(ValueError, match="0"):
        MARKETS.clamp_limit(0)


def test_the_documented_page_ceilings_are_pinned() -> None:
    """`/events` caps at 200 and `/markets/trades` at 1000; a silent edit must fail here."""
    assert EVENTS.max_limit == 200
    assert TRADES.max_limit == 1000


def test_every_endpoint_in_the_table_costs_ten_tokens_per_request() -> None:
    """The 10-token default is a hypothesis recorded in one place; this pins the table."""
    for endpoint in (
        MARKETS,
        MARKET_ORDERBOOK,
        MARKET_ORDERBOOKS,
        EVENTS,
        EVENT,
        TRADES,
        CANDLESTICKS,
        SERIES,
        EXCHANGE_STATUS,
        ENDPOINT_COSTS,
    ):
        assert endpoint.cost_tokens == 10
    assert CANDLESTICKS.max_periods == 3


def test_one_refill_tick_permits_exactly_one_further_request() -> None:
    """100 tokens/s, 10-token requests, a 0.1 s advance: one acquire, then a wait."""
    clock = FakeClock()
    budget = InProcessBudget(capacity_tokens_per_s=100, clock=clock)

    async def run() -> None:
        for _ in range(10):
            await budget.acquire(MARKET_ORDERBOOK)  # drains the bucket to nothing
        clock.advance(0.1)  # refills exactly one request's worth
        await budget.acquire(MARKET_ORDERBOOK)
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(budget.acquire(MARKET_ORDERBOOK), timeout=HANG_BOUND_S)
        clock.advance(0.1)
        await budget.acquire(MARKET_ORDERBOOK)

    asyncio.run(run())


def test_the_bucket_never_refills_above_capacity() -> None:
    """Ten idle seconds would bank 1000 tokens; the cap keeps the burst at 100."""
    clock = FakeClock()
    budget = InProcessBudget(capacity_tokens_per_s=100, clock=clock)
    unit = Endpoint(name="/test/one-token", cost_tokens=1)

    async def run() -> None:
        clock.advance(10.0)
        for _ in range(100):
            await budget.acquire(unit)
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(budget.acquire(unit), timeout=HANG_BOUND_S)

    asyncio.run(run())


def test_a_lane_budget_is_the_derated_tier_share() -> None:
    """An operator enters the true tier; the 0.8 derating lives in one place."""
    budget = InProcessBudget.for_lane(200, FakeClock())
    assert budget.capacity_tokens_per_s == 160


def test_a_lane_that_derates_to_zero_is_refused() -> None:
    """A lane of 1 token/s rounds to a bucket that cannot admit any request."""
    with pytest.raises(ValueError, match="1"):
        InProcessBudget.for_lane(1, FakeClock())


def test_a_request_larger_than_the_whole_bucket_is_refused_not_awaited() -> None:
    """No wait can make it fit, so waiting would be a hang; a per-item cost over the
    lane capacity is a configuration bug named at the acquire."""
    clock = FakeClock()
    budget = InProcessBudget(capacity_tokens_per_s=5, clock=clock)

    with pytest.raises(ValueError, match="10"):
        asyncio.run(budget.acquire(MARKET_ORDERBOOK))
    with pytest.raises(ValueError, match="1000"):
        asyncio.run(budget.acquire(MARKET_ORDERBOOKS, items=100))
