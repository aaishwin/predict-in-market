"""Plan Task 4: `resolve(venue, frames)` joins the discovery frames of one walk into a batch."""

import json
from collections.abc import Sequence
from typing import Any

import pytest

from pme.bronze.segment import RawFrame
from pme.contracts.enums import GroupRole, GroupSemantics, MarketStatus
from pme.contracts.identity import (
    IdentityBatch,
    IdentityReason,
    MarketIdentity,
    UnresolvedIdentity,
    VenueEventIdentity,
    VenueSeriesIdentity,
)
from pme.identity.resolver import resolve

TS_RECV_MS = 1_765_791_600_000


def frame(venue: str, route: str, body: object) -> RawFrame:
    payload = body if isinstance(body, bytes) else json.dumps(body).encode("utf-8")
    return RawFrame(
        market_id=f"{venue}:{route}",
        ts_recv_ms=TS_RECV_MS,
        ts_exchange_ms=None,
        conn_epoch=0,
        seq=None,
        clock_value="",
        payload=payload,
    )


# ------------------------------------------------------------------ frame builders


def pm_market(
    market_id: str, *, tokens: tuple[str, str] | None = None, **overrides: Any
) -> dict[str, Any]:
    yes, no = tokens if tokens is not None else (f"{market_id}-yes", f"{market_id}-no")
    payload: dict[str, Any] = {
        "id": market_id,
        "version": "v1",
        "clobTokenIds": json.dumps([yes, no]),
        "outcomes": '["Yes", "No"]',
        "closed": False,
        "conditionId": f"0x{market_id}",
    }
    payload.update(overrides)
    return payload


def pm_markets_frame(*markets: dict[str, Any]) -> RawFrame:
    return frame("polymarket", "/markets", {"markets": list(markets)})


def pm_event(event_id: str, market_ids: Sequence[str], **overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "id": event_id,
        "title": f"event {event_id}",
        "markets": [{"id": market_id} for market_id in market_ids],
    }
    payload.update(overrides)
    return payload


def pm_events_frame(*events: dict[str, Any]) -> RawFrame:
    return frame("polymarket", "/events", {"events": list(events)})


def ks_market(ticker: str, **overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "ticker": ticker,
        "event_ticker": "KX-EVT-1",
        "market_type": "binary",
        "status": "active",
    }
    payload.update(overrides)
    return payload


def ks_markets_frame(*markets: dict[str, Any]) -> RawFrame:
    return frame("kalshi", "/markets", {"markets": list(markets)})


def ks_event(event_ticker: str, **overrides: Any) -> dict[str, Any]:
    return {"event_ticker": event_ticker, **overrides}


def ks_events_frame(*events: dict[str, Any]) -> RawFrame:
    return frame("kalshi", "/events", {"events": list(events)})


def ks_series_frame(*series: object) -> RawFrame:
    return frame("kalshi", "/series", {"series": list(series)})


def market_by_id(batch: IdentityBatch, market_id: str) -> MarketIdentity:
    found = [market for market in batch.markets if market.market_id == market_id]
    assert len(found) == 1, f"expected exactly one {market_id}, got {batch.markets!r}"
    return found[0]


def unresolved_pairs(batch: IdentityBatch) -> list[tuple[str, IdentityReason]]:
    assert all(isinstance(item, UnresolvedIdentity) for item in batch.unresolved)
    return [(item.venue_market_id, item.reason) for item in batch.unresolved]


# ------------------------------------------------------------------ Polymarket groups


def test_a_market_listed_by_a_single_market_event_is_whole_cardinality_one_independent() -> None:
    batch = resolve(
        "polymarket",
        [pm_markets_frame(pm_market("m1")), pm_events_frame(pm_event("e1", ["m1"]))],
    )

    assert batch.venue == "polymarket"
    assert batch.series == ()
    assert unresolved_pairs(batch) == []
    assert len(batch.markets) == 1
    market = batch.markets[0]
    assert market.market_id == "polymarket:m1"
    assert market.venue_event_id == "e1"
    assert market.group_role is GroupRole.WHOLE
    assert market.group_cardinality == 1
    assert market.group_semantics is GroupSemantics.INDEPENDENT
    assert batch.events == (
        VenueEventIdentity(
            venue="polymarket",
            venue_id="e1",
            title="event e1",
            category=None,
            enable_neg_risk=None,
            neg_risk_augmented=None,
            mutually_exclusive=None,
            collateral_return_type=None,
        ),
    )


def test_a_market_listed_twice_by_its_only_event_is_still_whole_cardinality_one() -> None:
    batch = resolve(
        "polymarket",
        [
            pm_markets_frame(pm_market("m1")),
            pm_events_frame(pm_event("e1", ["m1", "m1"])),
        ],
    )

    assert unresolved_pairs(batch) == []
    assert len(batch.markets) == 1
    market = batch.markets[0]
    assert market.market_id == "polymarket:m1"
    assert market.venue_event_id == "e1"
    assert market.group_role is GroupRole.WHOLE
    assert market.group_cardinality == 1
    assert market.group_semantics is GroupSemantics.INDEPENDENT


def test_a_repeated_listing_does_not_inflate_the_member_cardinality() -> None:
    batch = resolve(
        "polymarket",
        [
            pm_markets_frame(pm_market("m2"), pm_market("m3")),
            pm_events_frame(pm_event("e1", ["m2", "m3", "m2"])),
        ],
    )

    assert unresolved_pairs(batch) == []
    assert [market.market_id for market in batch.markets] == [
        "polymarket:m2",
        "polymarket:m3",
    ]
    for market in batch.markets:
        assert market.group_role is GroupRole.MEMBER
        assert market.group_cardinality == 2
        assert market.group_semantics is GroupSemantics.INDEPENDENT


def test_a_neg_risk_event_makes_every_market_a_three_member_one_yes_group() -> None:
    event = pm_event("e1", ["m1", "m2", "m3"], enableNegRisk=True)
    batch = resolve(
        "polymarket",
        [
            pm_markets_frame(pm_market("m1"), pm_market("m2"), pm_market("m3")),
            pm_events_frame(event),
        ],
    )

    assert unresolved_pairs(batch) == []
    assert [market.market_id for market in batch.markets] == [
        "polymarket:m1",
        "polymarket:m2",
        "polymarket:m3",
    ]
    for market in batch.markets:
        assert market.venue_event_id == "e1"
        assert market.group_role is GroupRole.MEMBER
        assert market.group_cardinality == 3
        assert market.group_semantics is GroupSemantics.ONE_YES
    assert len(batch.events) == 1
    assert batch.events[0].enable_neg_risk is True


def test_neg_risk_on_the_market_of_a_plain_event_still_gives_one_yes() -> None:
    event = pm_event("e1", ["m1", "m2"], enableNegRisk=False)
    batch = resolve(
        "polymarket",
        [
            pm_markets_frame(pm_market("m1", negRisk=True), pm_market("m2")),
            pm_events_frame(event),
        ],
    )

    assert unresolved_pairs(batch) == []
    assert len(batch.events) == 1
    assert batch.events[0].enable_neg_risk is False
    flagged = market_by_id(batch, "polymarket:m1")
    assert flagged.group_role is GroupRole.MEMBER
    assert flagged.group_cardinality == 2
    assert flagged.group_semantics is GroupSemantics.ONE_YES
    plain = market_by_id(batch, "polymarket:m2")
    assert plain.group_role is GroupRole.MEMBER
    assert plain.group_cardinality == 2
    assert plain.group_semantics is GroupSemantics.INDEPENDENT


# ------------------------------------------------------------------ Polymarket ownership


def test_a_market_listed_by_no_event_is_event_unknown() -> None:
    batch = resolve(
        "polymarket",
        [
            pm_markets_frame(pm_market("m1"), pm_market("m2")),
            pm_events_frame(pm_event("e1", ["m2"])),
        ],
    )

    assert [market.market_id for market in batch.markets] == ["polymarket:m2"]
    assert unresolved_pairs(batch) == [("m1", IdentityReason.EVENT_UNKNOWN)]
    assert "m1" in batch.unresolved[0].detail


def test_a_market_listed_by_two_events_is_multi_event_member() -> None:
    batch = resolve(
        "polymarket",
        [
            pm_markets_frame(pm_market("m1")),
            pm_events_frame(pm_event("e1", ["m1"])),
            pm_events_frame(pm_event("e2", ["m1"])),
        ],
    )

    assert batch.markets == ()
    assert unresolved_pairs(batch) == [("m1", IdentityReason.MULTI_EVENT_MEMBER)]
    detail = batch.unresolved[0].detail
    assert "e1" in detail and "e2" in detail


def test_two_markets_claiming_one_token_id_resolve_the_first_and_conflict_the_second() -> None:
    owner = pm_market("m1", tokens=("shared-token", "m1-no"))
    claimant = pm_market("m2", tokens=("shared-token", "m2-no"))
    batch = resolve(
        "polymarket",
        [
            pm_markets_frame(owner, claimant),
            pm_events_frame(pm_event("e1", ["m1", "m2"])),
        ],
    )

    assert [market.market_id for market in batch.markets] == ["polymarket:m1"]
    assert unresolved_pairs(batch) == [("m2", IdentityReason.TOKEN_ID_CONFLICT)]
    assert "m1" in batch.unresolved[0].detail, "the conflict names the owning market"
    resolved_owner = market_by_id(batch, "polymarket:m1")
    assert [outcome.token_id for outcome in resolved_owner.outcomes] == [
        "shared-token",
        "m1-no",
    ]


def test_a_market_whose_own_two_token_ids_are_equal_is_a_token_id_conflict() -> None:
    batch = resolve(
        "polymarket",
        [
            pm_markets_frame(pm_market("m1", tokens=("same-token", "same-token"))),
            pm_events_frame(pm_event("e1", ["m1"])),
        ],
    )

    assert batch.markets == ()
    assert unresolved_pairs(batch) == [("m1", IdentityReason.TOKEN_ID_CONFLICT)]
    assert "same-token" in batch.unresolved[0].detail


def test_a_repeated_venue_market_id_across_pages_collapses_to_the_last_payload() -> None:
    first_page = pm_markets_frame(pm_market("m1", closed=True, conditionId="0xold"))
    last_page = pm_markets_frame(pm_market("m1", closed=False, conditionId="0xnew"))
    batch = resolve(
        "polymarket",
        [first_page, last_page, pm_events_frame(pm_event("e1", ["m1"]))],
    )

    assert len(batch.markets) == 1
    market = batch.markets[0]
    assert market.market_id == "polymarket:m1"
    assert market.status is MarketStatus.ACTIVE
    assert [outcome.condition_id for outcome in market.outcomes] == ["0xnew", "0xnew"]


# ------------------------------------------------------------------ Polymarket frame routing


def test_books_and_orderbook_frames_are_ignored() -> None:
    batch = resolve(
        "polymarket",
        [
            pm_markets_frame(pm_market("m1")),
            frame("polymarket", "/books", {"markets": [pm_market("m2")]}),
            frame("polymarket", "/markets/orderbooks", {"markets": [pm_market("m3")]}),
            pm_events_frame(pm_event("e1", ["m1", "m2", "m3"])),
        ],
    )

    assert [market.market_id for market in batch.markets] == ["polymarket:m1"]
    assert batch.unresolved == ()
    assert batch.markets[0].group_cardinality == 3, "the event still lists three members"


def test_a_polymarket_series_frame_contributes_nothing() -> None:
    batch = resolve(
        "polymarket",
        [
            pm_markets_frame(pm_market("m1")),
            pm_events_frame(pm_event("e1", ["m1"])),
            frame("polymarket", "/series", {"series": [{"ticker": "PM-S-1", "title": "S"}]}),
        ],
    )

    assert batch.series == ()
    assert [market.market_id for market in batch.markets] == ["polymarket:m1"]


@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
def test_a_walk_with_no_market_frames_or_no_event_frames_resolves_nothing(venue: str) -> None:
    if venue == "polymarket":
        markets_frame = pm_markets_frame(pm_market("m1"))
        events_frame = pm_events_frame(pm_event("e1", ["m1"]))
    else:
        markets_frame = ks_markets_frame(ks_market("KX-1"))
        events_frame = ks_events_frame(ks_event("KX-EVT-1"))

    for frames in ([], [markets_frame], [events_frame]):
        batch = resolve(venue, frames)
        assert batch == IdentityBatch(venue=venue)
        assert batch.series == ()
        assert batch.events == ()
        assert batch.markets == ()
        assert batch.unresolved == ()


@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
def test_an_unreadable_frame_is_skipped_without_raising(venue: str) -> None:
    batch = resolve(
        venue,
        [
            frame(venue, "/markets", b"not json"),
            frame(venue, "/markets", b"\xff\xfe\xfd"),
            frame(venue, "/markets", {"markets": "not-a-list"}),
            frame(venue, "/markets", [1, 2, 3]),
            frame(venue, "/events", b"{unterminated"),
            frame(venue, "/events", {"events": {"event_ticker": "KX-EVT-1"}}),
        ],
    )

    assert batch == IdentityBatch(venue=venue)


def test_a_polymarket_walk_skips_unusable_market_and_event_entries() -> None:
    batch = resolve(
        "polymarket",
        [
            frame(
                "polymarket",
                "/markets",
                {"markets": ["not-an-object", {"no-id": 1}, pm_market("m1")]},
            ),
            frame(
                "polymarket",
                "/events",
                {"events": ["not-an-object", {"title": "no id"}, pm_event("e1", ["m1"])]},
            ),
        ],
    )

    assert [market.market_id for market in batch.markets] == ["polymarket:m1"]
    assert batch.unresolved == ()
    assert [event.venue_id for event in batch.events] == ["e1"]


# ------------------------------------------------------------------ Kalshi


def test_a_kalshi_market_with_a_matching_event_resolves() -> None:
    batch = resolve(
        "kalshi",
        [ks_markets_frame(ks_market("KX-1")), ks_events_frame(ks_event("KX-EVT-1"))],
    )

    assert batch.venue == "kalshi"
    assert unresolved_pairs(batch) == []
    assert len(batch.markets) == 1
    market = batch.markets[0]
    assert market.market_id == "kalshi:KX-1"
    assert market.venue_event_id == "KX-EVT-1"
    assert market.venue_series_id is None
    assert market.group_role is GroupRole.WHOLE
    assert market.group_cardinality == 1
    assert market.group_semantics is GroupSemantics.INDEPENDENT
    assert batch.events == (VenueEventIdentity(venue="kalshi", venue_id="KX-EVT-1"),)


def test_kalshi_member_count_is_the_number_of_markets_sharing_the_event_in_the_walk() -> None:
    batch = resolve(
        "kalshi",
        [
            ks_markets_frame(
                ks_market("KX-1", event_ticker="KX-EVT-1"),
                ks_market("KX-2", event_ticker="KX-EVT-1"),
                ks_market("KX-3", event_ticker="KX-EVT-1"),
                ks_market("KX-4", event_ticker="KX-EVT-2"),
            ),
            ks_events_frame(ks_event("KX-EVT-1"), ks_event("KX-EVT-2")),
        ],
    )

    assert unresolved_pairs(batch) == []
    for ticker in ("KX-1", "KX-2", "KX-3"):
        market = market_by_id(batch, f"kalshi:{ticker}")
        assert market.group_role is GroupRole.MEMBER
        assert market.group_cardinality == 3
        assert market.group_semantics is GroupSemantics.INDEPENDENT
    lone = market_by_id(batch, "kalshi:KX-4")
    assert lone.group_role is GroupRole.WHOLE
    assert lone.group_cardinality == 1
    assert lone.venue_event_id == "KX-EVT-2"


@pytest.mark.parametrize(
    "event_fields",
    [{"collateral_return_type": "MECNET"}, {"mutually_exclusive": True}],
)
def test_a_kalshi_group_event_with_mecnet_or_mutually_exclusive_is_one_yes(
    event_fields: dict[str, Any],
) -> None:
    event = ks_event("KX-EVT-1", **event_fields)
    batch = resolve(
        "kalshi",
        [
            ks_markets_frame(
                ks_market("KX-1", event_ticker="KX-EVT-1"),
                ks_market("KX-2", event_ticker="KX-EVT-1"),
            ),
            ks_events_frame(event),
        ],
    )

    assert unresolved_pairs(batch) == []
    assert [market.market_id for market in batch.markets] == ["kalshi:KX-1", "kalshi:KX-2"]
    for market in batch.markets:
        assert market.group_role is GroupRole.MEMBER
        assert market.group_cardinality == 2
        assert market.group_semantics is GroupSemantics.ONE_YES


def test_a_kalshi_plain_group_event_stays_independent() -> None:
    batch = resolve(
        "kalshi",
        [
            ks_markets_frame(
                ks_market("KX-1", event_ticker="KX-EVT-1"),
                ks_market("KX-2", event_ticker="KX-EVT-1"),
            ),
            ks_events_frame(
                ks_event("KX-EVT-1", mutually_exclusive=False, collateral_return_type="NONE")
            ),
        ],
    )

    assert [market.group_semantics for market in batch.markets] == [
        GroupSemantics.INDEPENDENT,
        GroupSemantics.INDEPENDENT,
    ]


def test_a_kalshi_market_whose_event_ticker_has_no_event_is_event_unknown() -> None:
    batch = resolve(
        "kalshi",
        [
            ks_markets_frame(
                ks_market("KX-1", event_ticker="KX-EVT-404"),
                ks_market("KX-2", event_ticker="KX-EVT-1"),
            ),
            ks_events_frame(ks_event("KX-EVT-1")),
        ],
    )

    assert [market.market_id for market in batch.markets] == ["kalshi:KX-2"]
    assert unresolved_pairs(batch) == [("KX-1", IdentityReason.EVENT_UNKNOWN)]
    assert "KX-EVT-404" in batch.unresolved[0].detail


def test_a_kalshi_market_with_no_event_ticker_is_event_unknown() -> None:
    payload = ks_market("KX-1")
    del payload["event_ticker"]
    batch = resolve("kalshi", [ks_markets_frame(payload), ks_events_frame(ks_event("KX-EVT-1"))])

    assert batch.markets == ()
    assert unresolved_pairs(batch) == [("KX-1", IdentityReason.EVENT_UNKNOWN)]


def test_kalshi_series_frames_populate_the_batch_and_the_market_series_id() -> None:
    batch = resolve(
        "kalshi",
        [
            ks_markets_frame(ks_market("KX-1", event_ticker="KX-EVT-1")),
            ks_events_frame(ks_event("KX-EVT-1", series_ticker="KX-SERIES-1")),
            ks_series_frame({"ticker": "KX-SERIES-1", "title": "S"}),
        ],
    )

    assert batch.series == (VenueSeriesIdentity(venue="kalshi", venue_id="KX-SERIES-1", title="S"),)
    assert [market.venue_series_id for market in batch.markets] == ["KX-SERIES-1"]


def test_a_kalshi_series_frame_without_a_ticker_is_skipped() -> None:
    batch = resolve(
        "kalshi",
        [
            ks_markets_frame(ks_market("KX-1")),
            ks_events_frame(ks_event("KX-EVT-1")),
            ks_series_frame({"title": "no ticker"}, "not-an-object"),
        ],
    )

    assert batch.series == ()
    assert [market.market_id for market in batch.markets] == ["kalshi:KX-1"]


def test_kalshi_combo_and_scalar_markets_land_in_unresolved_with_their_reasons() -> None:
    batch = resolve(
        "kalshi",
        [
            ks_markets_frame(
                ks_market("KX-COMBO", mve_collection_ticker="KX-MVE-1"),
                ks_market("KX-SCALAR", market_type="scalar"),
                ks_market("KX-OK"),
            ),
            ks_events_frame(ks_event("KX-EVT-1")),
        ],
    )

    assert [market.market_id for market in batch.markets] == ["kalshi:KX-OK"]
    assert unresolved_pairs(batch) == [
        ("KX-COMBO", IdentityReason.COMBO_MARKET),
        ("KX-SCALAR", IdentityReason.SCALAR_MARKET),
    ]
    for unresolved in batch.unresolved:
        assert unresolved.venue == "kalshi"
        assert unresolved.detail


def test_a_kalshi_market_with_no_readable_status_is_skipped_silently() -> None:
    no_status = ks_market("KX-NOSTATUS")
    del no_status["status"]
    unknown = ks_market("KX-BOGUS", status="launched")
    batch = resolve(
        "kalshi",
        [
            ks_markets_frame(no_status, unknown, ks_market("KX-OK")),
            ks_events_frame(ks_event("KX-EVT-1")),
        ],
    )

    assert [market.market_id for market in batch.markets] == ["kalshi:KX-OK"]
    assert batch.unresolved == ()


def test_a_kalshi_orderbooks_frame_is_ignored() -> None:
    batch = resolve(
        "kalshi",
        [
            ks_markets_frame(ks_market("KX-1")),
            frame("kalshi", "/markets/orderbooks", {"markets": [ks_market("KX-2")]}),
            ks_events_frame(ks_event("KX-EVT-1")),
        ],
    )

    assert [market.market_id for market in batch.markets] == ["kalshi:KX-1"]
    assert batch.unresolved == ()


# ------------------------------------------------------------------ venue guard


@pytest.mark.parametrize("venue", ["other", "", "KALSHI", "Polymarket", "kalshi "])
def test_an_unknown_venue_raises_value_error(venue: str) -> None:
    with pytest.raises(ValueError):
        resolve(venue, [])


def test_an_unknown_venue_raises_value_error_even_with_frames() -> None:
    frames = [pm_markets_frame(pm_market("m1")), pm_events_frame(pm_event("e1", ["m1"]))]

    with pytest.raises(ValueError):
        resolve("other", frames)
