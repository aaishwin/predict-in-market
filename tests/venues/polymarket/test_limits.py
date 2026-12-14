import asyncio

import pytest

from pme.platform.clock import FakeClock
from pme.venues.polymarket.limits import (
    CLOB_BOOK,
    CLOB_BOOKS,
    CLOB_PRICE,
    DATA_PRICES_HISTORY,
    DATA_TOKENS,
    DERATE,
    GAMMA_EVENTS,
    GAMMA_MARKET,
    GAMMA_MARKETS,
    GAMMA_MARKETS_KEYSET,
    POOL_CAPS,
    WINDOW_S,
    Endpoint,
    InProcessBudget,
    window_allowance,
)

HANG_BOUND_S = 0.01


def test_the_published_count_is_derated_in_exactly_one_place() -> None:
    for pool, cap in POOL_CAPS.items():
        assert window_allowance(pool) == int(cap * DERATE), pool
    assert window_allowance("gamma:markets") == 240
    assert window_allowance("gamma:listing") == 720
    assert window_allowance("gamma") == 3200
    assert window_allowance("clob:book") == 1200
    assert window_allowance("clob:books") == 400
    assert window_allowance("clob") == 7200
    assert window_allowance("data") == 640
    assert window_allowance("data:prices-history") == 160


def test_the_derate_leaves_headroom_below_every_published_cap() -> None:
    for pool, cap in POOL_CAPS.items():
        assert window_allowance(pool) < cap, pool


def test_an_unknown_pool_is_refused_not_silently_unlimited() -> None:
    with pytest.raises(ValueError, match="not a pool"):
        window_allowance("gamma:nope")


def test_a_request_charges_its_route_pool_its_surface_pool_and_the_combined_listing() -> None:
    budget = InProcessBudget(clock=FakeClock())

    asyncio.run(budget.acquire(GAMMA_MARKETS))

    assert budget.charged("gamma:markets") == 1
    assert budget.charged("gamma") == 1
    assert budget.charged("gamma:listing") == 1
    assert budget.charged("clob") == 0


def test_both_gamma_listing_routes_share_the_combined_pool() -> None:
    budget = InProcessBudget(clock=FakeClock())

    async def run() -> None:
        await budget.acquire(GAMMA_MARKETS)
        await budget.acquire(GAMMA_MARKETS_KEYSET)
        await budget.acquire(GAMMA_EVENTS)

    asyncio.run(run())

    assert budget.charged("gamma:listing") == 3
    assert budget.charged("gamma:markets") == 2
    assert budget.charged("gamma:events") == 1


def test_a_single_read_is_bounded_by_its_surface_pool_alone() -> None:
    budget = InProcessBudget(clock=FakeClock())

    asyncio.run(budget.acquire(GAMMA_MARKET))

    assert budget.charged("gamma") == 1
    assert budget.charged("gamma:listing") == 0
    assert budget.charged("gamma:markets") == 0


def test_price_shares_the_book_pool() -> None:
    budget = InProcessBudget(clock=FakeClock())

    asyncio.run(budget.acquire(CLOB_PRICE))

    assert budget.charged("clob:book") == 1
    assert budget.charged("clob:books") == 0


def test_a_page_of_a_hundred_ids_is_charged_once() -> None:
    budget = InProcessBudget(clock=FakeClock())

    asyncio.run(budget.acquire(GAMMA_MARKETS, items=100))

    assert budget.charged("gamma:markets") == 1
    assert budget.charged("gamma:listing") == 1
    assert budget.charged("gamma") == 1


def test_a_batch_of_five_hundred_ids_is_one_request_not_five_hundred() -> None:
    budget = InProcessBudget(clock=FakeClock())

    asyncio.run(budget.acquire(CLOB_BOOKS, items=500))

    assert budget.charged("clob:books") == 1
    assert budget.charged("clob") == 1


def test_a_batch_over_the_id_cap_is_refused_before_a_charge() -> None:
    assert CLOB_BOOKS.check_items(500) == 500
    with pytest.raises(ValueError, match="at most 500 ids"):
        CLOB_BOOKS.check_items(501)

    budget = InProcessBudget(clock=FakeClock())
    with pytest.raises(ValueError, match="chunk it"):
        asyncio.run(budget.acquire(CLOB_BOOKS, items=501))
    assert budget.charged("clob:books") == 0


def test_an_item_count_that_is_not_a_count_is_refused() -> None:
    for items in (0, -1, True):
        with pytest.raises(ValueError, match="at least one item"):
            GAMMA_MARKETS.check_items(items)


def test_the_window_admits_exactly_the_derated_allowance() -> None:
    clock = FakeClock()
    budget = InProcessBudget(clock=clock)
    probe = Endpoint(name="/probe", surface="data", method="GET", pools=("data:prices-history",))
    allowance = window_allowance("data:prices-history")

    async def run() -> None:
        for _ in range(allowance):
            await budget.acquire(probe)
        assert budget.wait_s(probe) > 0.0

    asyncio.run(run())
    assert budget.charged("data:prices-history") == allowance


def test_the_wait_is_the_seconds_until_the_oldest_charge_leaves_the_window() -> None:
    clock = FakeClock()
    budget = InProcessBudget(clock=clock)
    probe = Endpoint(name="/probe", surface="data", method="GET", pools=("data:prices-history",))

    async def run() -> None:
        for _ in range(window_allowance("data:prices-history")):
            await budget.acquire(probe)

    asyncio.run(run())
    assert budget.wait_s(probe) == pytest.approx(WINDOW_S)

    clock.advance(4.0)
    assert budget.wait_s(probe) == pytest.approx(WINDOW_S - 4.0)

    clock.advance(WINDOW_S)
    assert budget.wait_s(probe) == 0.0
    assert budget.charged("data:prices-history") == 0


def test_a_full_window_refuses_to_return_until_the_clock_moves() -> None:
    clock = FakeClock()
    budget = InProcessBudget(clock=clock)
    probe = Endpoint(name="/probe", surface="data", method="GET", pools=("data:prices-history",))

    async def run() -> None:
        for _ in range(window_allowance("data:prices-history")):
            await budget.acquire(probe)
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(budget.acquire(probe), timeout=HANG_BOUND_S)
        clock.advance(WINDOW_S)
        await budget.acquire(probe)

    asyncio.run(run())


def test_a_spent_pool_blocks_a_request_that_charges_it_alongside_a_free_one() -> None:
    clock = FakeClock()
    budget = InProcessBudget(clock=clock)
    both = Endpoint(
        name="/probe", surface="data", method="GET", pools=("data", "data:prices-history")
    )

    async def run() -> None:
        for _ in range(window_allowance("data:prices-history")):
            await budget.acquire(both)
        assert budget.wait_s(both) == pytest.approx(WINDOW_S)

    asyncio.run(run())


def test_an_endpoint_refuses_a_table_entry_that_cannot_throttle_anything() -> None:
    good: dict[str, object] = {
        "name": "/probe",
        "surface": "data",
        "method": "GET",
        "pools": ("data",),
    }
    for broken, match in (
        ({"name": "probe"}, "starting with '/'"),
        ({"surface": "nasdaq"}, "not a surface"),
        ({"method": "PUT"}, "not a method"),
        ({"pools": ()}, "charges no pool"),
        ({"pools": ("data", "data")}, "repeats a pool"),
        ({"pools": ("data:nope",)}, "not a pool"),
        ({"max_ids": 0}, "not a usable ceiling"),
        ({"max_limit": 0}, "not a usable ceiling"),
    ):
        with pytest.raises(ValueError, match=match):
            Endpoint(**{**good, **broken})  # type: ignore[arg-type]


def test_the_page_size_is_capped_at_the_published_ceiling_not_refused() -> None:
    assert GAMMA_MARKETS.clamp_limit(5000) == 100
    assert GAMMA_MARKETS.clamp_limit(None) is None
    assert GAMMA_MARKET.clamp_limit(37) == 37
    with pytest.raises(ValueError, match="not positive"):
        GAMMA_MARKETS.clamp_limit(0)


def test_the_venues_without_a_body_cap_do_not_invent_one() -> None:
    assert CLOB_BOOKS.max_ids == 500
    for endpoint in (GAMMA_MARKETS, CLOB_BOOK, DATA_TOKENS, DATA_PRICES_HISTORY):
        assert endpoint.max_ids is None
    assert GAMMA_MARKETS_KEYSET.max_ids is None
