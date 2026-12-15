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

HANG_BOUND_S = 0.01


def test_a_batch_is_charged_per_member_while_a_page_is_charged_once() -> None:
    assert MARKET_ORDERBOOKS.cost(100) == 100 * MARKET_ORDERBOOK.cost(1)
    assert MARKETS.cost(1) == MARKETS.cost(100) == 10


def test_an_oversized_batch_is_refused_not_chunked() -> None:
    with pytest.raises(ValueError, match="100"):
        MARKET_ORDERBOOKS.cost(101)


def test_depth_zero_means_every_level_and_survives_clamping() -> None:
    assert MARKET_ORDERBOOK.clamp_depth(0) == 0
    assert MARKET_ORDERBOOK.clamp_depth(100) == 100
    with pytest.raises(ValueError, match="100"):
        MARKET_ORDERBOOK.clamp_depth(101)


def test_page_size_defaults_then_clamps_at_the_documented_ceiling() -> None:
    assert MARKETS.clamp_limit(None) == 100
    assert MARKETS.clamp_limit(5000) == 1000
    with pytest.raises(ValueError, match="0"):
        MARKETS.clamp_limit(0)


def test_the_documented_page_ceilings_are_pinned() -> None:
    assert EVENTS.max_limit == 200
    assert TRADES.max_limit == 1000


def test_every_endpoint_in_the_table_costs_ten_tokens_per_request() -> None:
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
    clock = FakeClock()
    budget = InProcessBudget(capacity_tokens_per_s=100, clock=clock)

    async def run() -> None:
        for _ in range(10):
            await budget.acquire(MARKET_ORDERBOOK)
        clock.advance(0.1)
        await budget.acquire(MARKET_ORDERBOOK)
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(budget.acquire(MARKET_ORDERBOOK), timeout=HANG_BOUND_S)
        clock.advance(0.1)
        await budget.acquire(MARKET_ORDERBOOK)

    asyncio.run(run())


def test_the_bucket_never_refills_above_capacity() -> None:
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
    budget = InProcessBudget.for_lane(200, FakeClock())
    assert budget.capacity_tokens_per_s == 160


def test_a_lane_that_derates_to_zero_is_refused() -> None:
    with pytest.raises(ValueError, match="1"):
        InProcessBudget.for_lane(1, FakeClock())


def test_a_request_larger_than_the_whole_bucket_is_refused_not_awaited() -> None:
    clock = FakeClock()
    budget = InProcessBudget(capacity_tokens_per_s=5, clock=clock)

    with pytest.raises(ValueError, match="10"):
        asyncio.run(budget.acquire(MARKET_ORDERBOOK))
    with pytest.raises(ValueError, match="1000"):
        asyncio.run(budget.acquire(MARKET_ORDERBOOKS, items=100))


def test_a_half_refill_survives_a_cancelled_wait_and_accumulates() -> None:
    clock = FakeClock()
    budget = InProcessBudget(capacity_tokens_per_s=100, clock=clock)

    async def run() -> None:
        for _ in range(10):
            await budget.acquire(MARKET_ORDERBOOK)
        clock.advance(0.05)
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(budget.acquire(MARKET_ORDERBOOK), timeout=HANG_BOUND_S)
        clock.advance(0.05)
        await budget.acquire(MARKET_ORDERBOOK)

    asyncio.run(run())


def test_a_monotonic_clock_that_steps_backwards_refills_nothing() -> None:
    clock = FakeClock()
    budget = InProcessBudget(capacity_tokens_per_s=100, clock=clock)

    async def run() -> None:
        for _ in range(10):
            await budget.acquire(MARKET_ORDERBOOK)
        clock.monotonic -= 5.0
        budget.refill()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(budget.acquire(MARKET_ORDERBOOK), timeout=HANG_BOUND_S)

    asyncio.run(run())
