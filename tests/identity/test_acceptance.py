"""Phase 9 task 7: acceptance proofs over the recorded identity fixtures.

Every test reads fixture bytes only: no network, no clock. The one database test runs against
the scratch Postgres from `_db.py`. The oracles are the fixtures' own payloads and the plan's
acceptance clauses, never a value produced by running the resolver once.
"""

import json
import socket
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any, LiteralString

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import dict_row

from pme.bronze.segment import RawFrame
from pme.contracts.enums import GroupRole, GroupSemantics
from pme.contracts.identity import IdentityBatch, IdentityReason, MarketIdentity
from pme.identity.resolver import resolve
from pme.store.market import write_identity

from ._db import ScratchDatabase, scratch_db  # noqa: F401

FIXTURES = Path(__file__).parent / "fixtures"
TS_RECV_MS = 1_766_000_000_000

KALSHI_MARKETS = "kalshi_markets_200.json"
KALSHI_EVENTS = "kalshi_events_200.json"
KALSHI_SERIES = "kalshi_series_200.json"
POLYMARKET_MARKETS_1 = "polymarket_markets_keyset_1.json"
POLYMARKET_MARKETS_2 = "polymarket_markets_keyset_2.json"
POLYMARKET_EVENTS = "polymarket_events_keyset_200.json"

MARKET_FLOOR = 190  # the 95% bar over a 200-market sample

CLEAN_SQL = "TRUNCATE venue_series, venue_event, outcome, market, market_version CASCADE"
MARKET_SQL = (
    "SELECT market_id, group_role, group_cardinality, group_semantics FROM market "
    "ORDER BY market_id"
)
OUTCOME_SQL = "SELECT market_id, count(*) AS n FROM outcome GROUP BY market_id ORDER BY market_id"


def fixture_bytes(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def fixture_json(name: str) -> Any:
    return json.loads(fixture_bytes(name))


def frame(venue: str, route: str, name: str) -> RawFrame:
    """One RawFrame over the fixture's bytes, the way the ingest tee records a response."""
    return RawFrame(
        market_id=f"{venue}:{route}",
        ts_recv_ms=TS_RECV_MS,
        ts_exchange_ms=None,
        conn_epoch=0,
        seq=None,
        clock_value="",
        payload=fixture_bytes(name),
    )


def market_frame(venue: str, name: str) -> RawFrame:
    return frame(venue, "/markets", name)


def event_frame(venue: str, name: str) -> RawFrame:
    return frame(venue, "/events", name)


def series_frame(venue: str, name: str) -> RawFrame:
    return frame(venue, "/series", name)


def kalshi_sample_frames() -> list[RawFrame]:
    return [
        market_frame("kalshi", KALSHI_MARKETS),
        event_frame("kalshi", KALSHI_EVENTS),
        series_frame("kalshi", KALSHI_SERIES),
    ]


def polymarket_sample_frames() -> list[RawFrame]:
    return [
        market_frame("polymarket", POLYMARKET_MARKETS_1),
        market_frame("polymarket", POLYMARKET_MARKETS_2),
        event_frame("polymarket", POLYMARKET_EVENTS),
    ]


def unresolved_summary(batch: IdentityBatch) -> str:
    reasons = Counter(item.reason.value for item in batch.unresolved)
    shown = "; ".join(
        f"{item.venue_market_id}: {item.reason.value} ({item.detail})"
        for item in batch.unresolved[:5]
    )
    return (
        f"resolved {len(batch.markets)} of {len(batch.markets) + len(batch.unresolved)}; "
        f"unresolved reasons {dict(sorted(reasons.items()))}; first unresolved: {shown or 'none'}"
    )


def assert_outcome_pairs(batch: IdentityBatch) -> None:
    wrong = [
        (market.market_id, len(market.outcomes))
        for market in batch.markets
        if len(market.outcomes) != 2
    ]
    assert not wrong, f"resolved markets without an exactly-two outcome pair: {wrong}"
    labels = [
        (market.market_id, outcome.label) for market in batch.markets for outcome in market.outcomes
    ]
    assert all(label for _, label in labels), f"a resolved outcome has an empty label: {labels[:5]}"


def assert_typed_unresolved(batch: IdentityBatch) -> None:
    untyped = [item for item in batch.unresolved if not isinstance(item.reason, IdentityReason)]
    assert not untyped, f"unresolved records with no IdentityReason: {untyped}"
    wordless = [item.venue_market_id for item in batch.unresolved if not item.detail]
    assert not wordless, f"unresolved records with no detail: {wordless}"


# ------------------------------------------------------------------ 200-market samples


def test_the_kalshi_200_market_sample_clears_the_95_percent_bar() -> None:
    sampled = fixture_json(KALSHI_MARKETS)["markets"]
    tickers = {market["ticker"] for market in sampled}
    event_items = fixture_json(KALSHI_EVENTS)["events"]
    events = {event["event_ticker"]: event for event in event_items}
    per_event = Counter(market["event_ticker"] for market in sampled)
    batch = resolve("kalshi", kalshi_sample_frames())

    total = len(batch.markets) + len(batch.unresolved)
    assert total == len(tickers) == 200, (
        f"batch holds {total} markets, the capture holds {len(tickers)}: "
        f"{unresolved_summary(batch)}"
    )
    assert_typed_unresolved(batch)
    assert_outcome_pairs(batch)
    reported = {market.venue_market_id for market in batch.markets}
    assert reported <= tickers, (
        f"resolved markets outside the capture: {sorted(reported - tickers)}"
    )
    unresolved_ids = {item.venue_market_id for item in batch.unresolved}
    assert unresolved_ids <= tickers, (
        f"unresolved markets outside the capture: {sorted(unresolved_ids - tickers)}"
    )

    assert len(batch.markets) >= MARKET_FLOOR, unresolved_summary(batch)

    # Group cardinality is honest: complete events were sampled, so each member's cardinality
    # equals the number of captured markets sharing its event ticker.
    one_yes_events = [
        ticker
        for ticker, event in events.items()
        if event["collateral_return_type"] == "MECNET" or event["mutually_exclusive"] is True
    ]
    assert not one_yes_events, (
        f"the capture now holds mutually exclusive events {one_yes_events}; the independent "
        f"expectation below must be revisited"
    )
    for market in batch.markets:
        assert market.venue_event_id in events, f"{market.market_id}: event not in the frame"
        event_ticker = market.venue_event_id or ""
        event = events[event_ticker]
        expected = per_event[event_ticker]
        assert market.group_cardinality == expected, (
            f"{market.market_id}: group_cardinality {market.group_cardinality}, "
            f"captured members of {event_ticker} {expected}; {unresolved_summary(batch)}"
        )
        expected_role = GroupRole.WHOLE if expected == 1 else GroupRole.MEMBER
        assert market.group_role is expected_role, (
            f"{market.market_id}: group_role {market.group_role.value} for {expected} members"
        )
        assert market.group_semantics is GroupSemantics.INDEPENDENT, (
            f"{market.market_id}: group_semantics {market.group_semantics.value} under a "
            f"non-exclusive event {event_ticker}"
        )
        assert market.venue_series_id == event["series_ticker"], (
            f"{market.market_id}: venue_series_id {market.venue_series_id}, "
            f"the event's series_ticker is {event['series_ticker']}"
        )
    assert len(batch.events) == len(events)
    assert len(batch.series) == 1


def test_the_polymarket_200_market_sample_clears_the_95_percent_bar() -> None:
    sampled = [
        market
        for name in (POLYMARKET_MARKETS_1, POLYMARKET_MARKETS_2)
        for market in fixture_json(name)["markets"]
    ]
    payloads = {market["id"]: market for market in sampled}
    ids = set(payloads)
    event_items = fixture_json(POLYMARKET_EVENTS)["events"]
    events = {str(event["id"]): event for event in event_items}
    owners: dict[str, str] = {}
    for event in event_items:
        for member in event.get("markets") or []:
            owners.setdefault(str(member["id"]), str(event["id"]))
    batch = resolve("polymarket", polymarket_sample_frames())

    total = len(batch.markets) + len(batch.unresolved)
    assert total == len(ids) == 200, (
        f"batch holds {total} markets, the capture holds {len(ids)}: {unresolved_summary(batch)}"
    )
    assert_typed_unresolved(batch)
    assert_outcome_pairs(batch)
    assert {market.venue_market_id for market in batch.markets} <= ids
    assert {item.venue_market_id for item in batch.unresolved} <= ids

    # The 95% bar: an all-unresolved batch fails here, with the reasons in the message.
    assert len(batch.markets) >= MARKET_FLOOR, unresolved_summary(batch)

    for market in batch.markets:
        event_id = market.venue_event_id or ""
        event = events[event_id]
        nested = event.get("markets") or []
        assert market.group_cardinality == len(nested), (
            f"{market.market_id}: group_cardinality {market.group_cardinality}, "
            f"event {event_id} nests {len(nested)} markets; {unresolved_summary(batch)}"
        )
        assert market.venue_market_id in owners and owners[market.venue_market_id] == event_id
        one_yes = (
            event.get("enableNegRisk") is True
            or payloads[market.venue_market_id].get("negRisk") is True
        )
        expected_semantics = GroupSemantics.ONE_YES if one_yes else GroupSemantics.INDEPENDENT
        assert market.group_semantics is expected_semantics, (
            f"{market.market_id}: group_semantics {market.group_semantics.value}, event "
            f"{event_id} enableNegRisk={event.get('enableNegRisk')} and the market's negRisk "
            f"is {payloads[market.venue_market_id].get('negRisk')}"
        )
    assert len(batch.events) == len(event_items)


# ------------------------------------------------------------------ token-id versions


def resolved_single_market(batch: IdentityBatch) -> MarketIdentity:
    assert not batch.unresolved, unresolved_summary(batch)
    assert len(batch.markets) == 1, f"expected one resolved market, got {len(batch.markets)}"
    market = batch.markets[0]
    assert len(market.outcomes) == 2
    return market


def version_frames(market_fixture: str) -> list[RawFrame]:
    return [
        market_frame("polymarket", market_fixture),
        event_frame("polymarket", "polymarket_v1_event.json"),
    ]


def test_the_v1_fixture_resolves_with_its_clob_token_ids() -> None:
    payload = fixture_json("polymarket_v1_market.json")["markets"][0]
    expected = json.loads(payload["clobTokenIds"])
    assert payload["version"] == "v1"
    assert payload["positionIds"] and payload["positionIds"] != expected, (
        "the v1 fixture must carry a different positionIds pair, or a wrong branch passes"
    )

    frames = version_frames("polymarket_v1_market.json")
    market = resolved_single_market(resolve("polymarket", frames))
    assert market.venue_market_id == payload["id"]
    assert market.venue_event_id == "30828"
    assert [outcome.token_id for outcome in market.outcomes] == expected, (
        f"v1 market picked {[outcome.token_id for outcome in market.outcomes]}, "
        f"the payload's clobTokenIds are {expected}"
    )
    assert [outcome.label for outcome in market.outcomes] == json.loads(payload["outcomes"])
    assert {outcome.condition_id for outcome in market.outcomes} == {payload["conditionId"]}


def test_the_v2_fixture_resolves_with_its_position_ids() -> None:
    payload = fixture_json("polymarket_v2_market.json")["markets"][0]
    expected = payload["positionIds"]
    assert payload["version"] == "v2"
    assert payload["clobTokenIds"] and json.loads(payload["clobTokenIds"]) != expected, (
        "the v2 fixture must still carry a different clobTokenIds pair, or a wrong branch passes"
    )

    frames = version_frames("polymarket_v2_market.json")
    market = resolved_single_market(resolve("polymarket", frames))
    assert market.venue_market_id == payload["id"]
    assert [outcome.token_id for outcome in market.outcomes] == expected, (
        f"v2 market picked {[outcome.token_id for outcome in market.outcomes]}, "
        f"the payload's positionIds are {expected}"
    )


def test_the_v2_fixture_with_null_clob_token_ids_resolves_through_position_ids() -> None:
    payload = fixture_json("polymarket_v2_null_clob_market.json")["markets"][0]
    expected = payload["positionIds"]
    assert payload["version"] == "v2"
    assert payload["clobTokenIds"] is None, "this fixture exists for a null clobTokenIds"

    market = resolved_single_market(
        resolve("polymarket", version_frames("polymarket_v2_null_clob_market.json"))
    )
    assert [outcome.token_id for outcome in market.outcomes] == expected


# ------------------------------------------------------------------ group rules


def test_the_negrisk_event_members_carry_the_event_cardinality_and_one_yes() -> None:
    event = fixture_json("polymarket_negrisk_event.json")["events"][0]
    nested_ids = [str(member["id"]) for member in event["markets"]]
    assert event["enableNegRisk"] is True
    assert len(nested_ids) == len(set(nested_ids)) > 1

    batch = resolve(
        "polymarket",
        [
            market_frame("polymarket", "polymarket_negrisk_markets.json"),
            event_frame("polymarket", "polymarket_negrisk_event.json"),
        ],
    )
    assert not batch.unresolved, unresolved_summary(batch)
    members = [market for market in batch.markets if market.venue_event_id == event["id"]]
    assert len(batch.markets) == len(members) == len(nested_ids), (
        f"resolved {len(members)} members for event {event['id']}, "
        f"the event nests {len(nested_ids)}; {unresolved_summary(batch)}"
    )
    assert {market.venue_market_id for market in members} == set(nested_ids)
    cardinalities = {market.group_cardinality for market in members}
    assert cardinalities == {len(nested_ids)}, (
        f"member cardinalities {sorted(cardinalities)}, event nests {len(nested_ids)}"
    )
    assert all(market.group_role is GroupRole.MEMBER for market in members)
    assert all(market.group_semantics is GroupSemantics.ONE_YES for market in members)
    assert_outcome_pairs(batch)


def test_the_mecnet_event_members_are_member_one_yes_with_the_captured_market_count() -> None:
    event = fixture_json("kalshi_mecnet_event.json")["events"][0]
    captured = fixture_json("kalshi_mecnet_markets.json")["markets"]
    series = fixture_json("kalshi_mecnet_series.json")["series"][0]
    assert event["collateral_return_type"] == "MECNET" and event["mutually_exclusive"] is True
    assert len(captured) == 3

    batch = resolve(
        "kalshi",
        [
            market_frame("kalshi", "kalshi_mecnet_markets.json"),
            event_frame("kalshi", "kalshi_mecnet_event.json"),
            series_frame("kalshi", "kalshi_mecnet_series.json"),
        ],
    )
    assert not batch.unresolved, unresolved_summary(batch)
    assert len(batch.markets) == len(captured), unresolved_summary(batch)
    assert {market.venue_market_id for market in batch.markets} == {
        market["ticker"] for market in captured
    }
    cardinalities = {market.group_cardinality for market in batch.markets}
    assert cardinalities == {len(captured)}, (
        f"member cardinalities {sorted(cardinalities)}, the capture holds {len(captured)} markets"
    )
    assert all(market.group_role is GroupRole.MEMBER for market in batch.markets)
    assert all(market.group_semantics is GroupSemantics.ONE_YES for market in batch.markets)
    assert {market.venue_event_id for market in batch.markets} == {event["event_ticker"]}
    assert {market.venue_series_id for market in batch.markets} == {event["series_ticker"]}
    assert [item.venue_id for item in batch.series] == [series["ticker"]]
    assert [item.collateral_return_type for item in batch.events] == ["MECNET"]
    assert_outcome_pairs(batch)


# ------------------------------------------------------------------ typed unresolved shapes


def test_the_combo_fixture_is_typed_unresolved_combo_market() -> None:
    combos = fixture_json("kalshi_combo_markets.json")["markets"]
    assert combos and all(market["mve_collection_ticker"] for market in combos)
    batch = resolve(
        "kalshi",
        [
            market_frame("kalshi", "kalshi_combo_markets.json"),
            event_frame("kalshi", "kalshi_combo_events.json"),
        ],
    )
    assert not batch.markets, f"a combo market resolved: {batch.markets}"
    assert_typed_unresolved(batch)
    assert {(item.venue_market_id, item.reason) for item in batch.unresolved} == {
        (market["ticker"], IdentityReason.COMBO_MARKET) for market in combos
    }, f"{unresolved_summary(batch)}"


def test_the_scalar_fixture_is_typed_unresolved_scalar_market() -> None:
    scalar = fixture_json("kalshi_scalar_market.json")["markets"][0]
    assert scalar["market_type"] == "scalar"
    batch = resolve(
        "kalshi",
        [
            market_frame("kalshi", "kalshi_scalar_market.json"),
            event_frame("kalshi", "kalshi_poll_event.json"),
        ],
    )
    assert not batch.markets, f"a scalar market resolved: {batch.markets}"
    assert_typed_unresolved(batch)
    assert [(item.venue_market_id, item.reason) for item in batch.unresolved] == [
        (scalar["ticker"], IdentityReason.SCALAR_MARKET)
    ], f"{unresolved_summary(batch)}"


# ------------------------------------------------------------------ cardinality between polls


def rows(
    conn: psycopg.Connection[Any],
    statement: LiteralString,
    params: dict[str, object] | None = None,
) -> list[dict[str, Any]]:
    # pi-lens-ignore: python-sql-injection
    cursor = conn.cursor(row_factory=dict_row).execute(statement, params or {})
    return [dict(row) for row in cursor.fetchall()]


def count_rows(conn: psycopg.Connection[Any], table: str) -> int:
    # pi-lens-ignore: python-sql-injection
    row = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))).fetchone()
    assert row is not None
    return int(row[0])


def market_state(conn: psycopg.Connection[Any]) -> dict[str, tuple[str, int, str]]:
    return {
        str(row["market_id"]): (
            str(row["group_role"]),
            int(row["group_cardinality"]),
            str(row["group_semantics"]),
        )
        for row in rows(conn, MARKET_SQL)
    }


def outcome_counts(conn: psycopg.Connection[Any]) -> dict[str, int]:
    return {str(row["market_id"]): int(row["n"]) for row in rows(conn, OUTCOME_SQL)}


def poll_frames(markets_fixture: str) -> list[RawFrame]:
    return [
        market_frame("kalshi", markets_fixture),
        event_frame("kalshi", "kalshi_poll_event.json"),
    ]


@pytest.fixture
def conn(request: pytest.FixtureRequest) -> Iterator[psycopg.Connection[Any]]:
    # The imported `scratch_db` fixture is collected from this module's namespace; it is looked
    # up by name here because naming it as a parameter would shadow the import above.
    database: ScratchDatabase = request.getfixturevalue("scratch_db")
    with psycopg.connect(database.dsn, autocommit=True) as connection:
        # pi-lens-ignore: python-sql-injection
        connection.execute(CLEAN_SQL)
        try:
            yield connection
        finally:
            # pi-lens-ignore: python-sql-injection
            connection.execute(CLEAN_SQL)


def group_triple(market: MarketIdentity) -> tuple[GroupRole, int, GroupSemantics]:
    return (market.group_role, market.group_cardinality, market.group_semantics)


@pytest.mark.integration
@pytest.mark.postgres
def test_a_cardinality_change_between_two_polls_updates_the_market_row(
    conn: psycopg.Connection[Any],
) -> None:
    poll1 = resolve("kalshi", poll_frames("kalshi_poll1_markets.json"))
    poll2 = resolve("kalshi", poll_frames("kalshi_poll2_markets.json"))
    assert not poll1.unresolved, unresolved_summary(poll1)
    assert not poll2.unresolved, unresolved_summary(poll2)
    assert len(poll1.markets) == 2 and len(poll2.markets) == 1
    before = {market.market_id: market for market in poll1.markets}
    target = poll2.markets[0].market_id
    after = poll2.markets[0]
    assert target in before
    assert group_triple(before[target]) == (
        GroupRole.MEMBER,
        2,
        GroupSemantics.ONE_YES,
    )
    assert group_triple(after) == (
        GroupRole.WHOLE,
        1,
        GroupSemantics.INDEPENDENT,
    )

    first_conflicts = write_identity(conn, poll1)
    assert first_conflicts == (), f"poll 1 conflicts: {first_conflicts}"
    first = market_state(conn)
    assert first[target] == ("MEMBER", 2, "one_yes"), f"after poll 1: {first}"
    assert len(first) == 2

    second_conflicts = write_identity(conn, poll2)
    assert second_conflicts == (), f"poll 2 conflicts: {second_conflicts}"

    state = market_state(conn)
    assert state[target] == (
        after.group_role.value,
        after.group_cardinality,
        after.group_semantics.value,
    ), f"after poll 2 the target row is {state.get(target)}, poll 2 says {after}"
    assert state[target] == ("WHOLE", 1, "independent")
    assert len(state) == 2, f"market rows after two polls: {state}"
    assert count_rows(conn, "market") == 2
    counts = outcome_counts(conn)
    assert counts == {market_id: 2 for market_id in state}, f"outcome rows per market: {counts}"
    assert count_rows(conn, "market_version") == 0


# ------------------------------------------------------------------ no-network guard


def test_the_fixtures_resolve_from_bytes_with_no_socket(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*args: object, **kwargs: object) -> None:
        raise AssertionError("the identity fixtures must resolve with no network access")

    monkeypatch.setattr(socket, "create_connection", boom)
    monkeypatch.setattr(socket, "getaddrinfo", boom)

    kalshi = resolve("kalshi", kalshi_sample_frames())
    polymarket = resolve("polymarket", polymarket_sample_frames())
    assert len(kalshi.markets) >= MARKET_FLOOR, unresolved_summary(kalshi)
    assert len(polymarket.markets) >= MARKET_FLOOR, unresolved_summary(polymarket)
    for name in ("kalshi_mecnet_markets.json", "polymarket_negrisk_markets.json"):
        assert fixture_bytes(name)
