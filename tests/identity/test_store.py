"""Plan Task 5: `pme.store.market.write_identity` and `pme.store.outcome` against Postgres.

Every test runs against the scratch database from `_db.py` and asserts on direct SQL reads with
`dict_row`: the canonical rows the writer leaves behind, the snapshot cardinality rule, the
token-ownership guard and the all-or-nothing transaction.
"""

import threading
from collections.abc import Iterator
from typing import Any, LiteralString

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import dict_row

from pme.contracts.enums import GroupRole, GroupSemantics, MarketStatus
from pme.contracts.identity import (
    IdentityBatch,
    IdentityOutcome,
    IdentityReason,
    MarketIdentity,
    UnresolvedIdentity,
    VenueEventIdentity,
    VenueSeriesIdentity,
)
from pme.store import outcome as outcome_store
from pme.store.market import token_conflict_detail, write_identity
from pme.store.outcome import token_owner, token_owners, upsert_outcomes

from ._db import ScratchDatabase, scratch_db  # noqa: F401

pytestmark = [pytest.mark.integration, pytest.mark.postgres]

CANONICAL_TABLES = ("venue_series", "venue_event", "market", "outcome", "market_version")

CLEAN_SQL = "TRUNCATE venue_series, venue_event, outcome, market, market_version CASCADE"
MARKET_COLUMNS = (
    "market_id, venue, venue_market_id, venue_event_id, venue_series_id, market_type, "
    "group_role, group_cardinality, group_semantics, status, question_id, neg_risk_market_id, "
    "neg_risk_request_id"
)
EVENT_COLUMNS = (
    "venue, venue_id, series_id, title, category, enable_neg_risk, neg_risk_augmented, "
    "mutually_exclusive, collateral_return_type"
)
SERIES_COLUMNS = "venue, venue_id, title, category, frequency, market_type"
OUTCOME_COLUMNS = "market_id, outcome_index, label, token_id, condition_id"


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


def table_counts(conn: psycopg.Connection[Any]) -> dict[str, int]:
    return {table: count_rows(conn, table) for table in CANONICAL_TABLES}


def binary_market(
    key: str,
    *,
    venue: str = "kalshi",
    token_ids: tuple[str | None, str | None] = (None, None),
    condition_id: str | None = None,
    group_role: GroupRole = GroupRole.MEMBER,
    group_cardinality: int = 2,
    group_semantics: GroupSemantics = GroupSemantics.ONE_YES,
    status: MarketStatus = MarketStatus.ACTIVE,
    **overrides: Any,
) -> MarketIdentity:
    labels = ("YES", "NO") if venue == "kalshi" else ("Yes", "No")
    fields: dict[str, Any] = {
        "venue": venue,
        "venue_market_id": key,
        "market_id": f"{venue}:{key}",
        "venue_event_id": "KX-EVT-1",
        "venue_series_id": "KX-SERIES-1",
        "market_type": "binary",
        "group_role": group_role,
        "group_cardinality": group_cardinality,
        "group_semantics": group_semantics,
        "status": status,
        "question_id": "Q-1",
        "neg_risk_market_id": "NRM-1",
        "neg_risk_request_id": "NRR-1",
        "outcomes": (
            IdentityOutcome(
                index=0,
                label=labels[0],
                token_id=token_ids[0],
                condition_id=condition_id,
            ),
            IdentityOutcome(
                index=1,
                label=labels[1],
                token_id=token_ids[1],
                condition_id=condition_id,
            ),
        ),
    }
    fields.update(overrides)
    return MarketIdentity(**fields)


SERIES = VenueSeriesIdentity(
    venue="kalshi",
    venue_id="KX-SERIES-1",
    title="Series title",
    category="Economics",
    frequency="daily",
)
EVENT = VenueEventIdentity(
    venue="kalshi",
    venue_id="KX-EVT-1",
    series_id="KX-SERIES-1",
    title="Event title",
    category="Economics",
    enable_neg_risk=True,
    neg_risk_augmented=False,
    mutually_exclusive=True,
    collateral_return_type="MECNET",
)


def market_rows(conn: psycopg.Connection[Any]) -> list[dict[str, Any]]:
    return rows(conn, f"SELECT {MARKET_COLUMNS} FROM market ORDER BY market_id")


def outcome_rows(conn: psycopg.Connection[Any]) -> list[dict[str, Any]]:
    return rows(conn, f"SELECT {OUTCOME_COLUMNS} FROM outcome ORDER BY market_id, outcome_index")


def one_market_row(conn: psycopg.Connection[Any], market_id: str) -> dict[str, Any]:
    found = [row for row in market_rows(conn) if row["market_id"] == market_id]
    assert len(found) == 1, f"expected exactly one market row for {market_id}, got {found}"
    return found[0]


# ------------------------------------------------------------------ idempotent write


def test_write_identity_twice_leaves_one_row_per_record_and_no_market_version(
    conn: psycopg.Connection[Any],
) -> None:
    first = binary_market(
        "KX-1",
        token_ids=("tok-1", "tok-2"),
        condition_id="0xcond-1",
        status=MarketStatus.ACTIVE,
    )
    second = binary_market(
        "KX-2",
        token_ids=("tok-3", "tok-4"),
        condition_id="0xcond-2",
        status=MarketStatus.CLOSED,
    )
    batch = IdentityBatch(
        venue="kalshi", series=(SERIES,), events=(EVENT,), markets=(first, second)
    )

    assert write_identity(conn, batch) == ()
    after_first = table_counts(conn)
    assert write_identity(conn, batch) == ()
    after_second = table_counts(conn)

    assert after_first == {
        "venue_series": 1,
        "venue_event": 1,
        "market": 2,
        "outcome": 4,
        "market_version": 0,
    }
    assert after_second == after_first
    assert rows(conn, f"SELECT {SERIES_COLUMNS} FROM venue_series") == [
        {
            "venue": "kalshi",
            "venue_id": "KX-SERIES-1",
            "title": "Series title",
            "category": "Economics",
            "frequency": "daily",
            "market_type": None,
        }
    ]
    assert rows(conn, f"SELECT {EVENT_COLUMNS} FROM venue_event") == [
        {
            "venue": "kalshi",
            "venue_id": "KX-EVT-1",
            "series_id": "KX-SERIES-1",
            "title": "Event title",
            "category": "Economics",
            "enable_neg_risk": True,
            "neg_risk_augmented": False,
            "mutually_exclusive": True,
            "collateral_return_type": "MECNET",
        }
    ]
    assert market_rows(conn) == [
        {
            "market_id": "kalshi:KX-1",
            "venue": "kalshi",
            "venue_market_id": "KX-1",
            "venue_event_id": "KX-EVT-1",
            "venue_series_id": "KX-SERIES-1",
            "market_type": "binary",
            "group_role": "MEMBER",
            "group_cardinality": 2,
            "group_semantics": "one_yes",
            "status": "ACTIVE",
            "question_id": "Q-1",
            "neg_risk_market_id": "NRM-1",
            "neg_risk_request_id": "NRR-1",
        },
        {
            "market_id": "kalshi:KX-2",
            "venue": "kalshi",
            "venue_market_id": "KX-2",
            "venue_event_id": "KX-EVT-1",
            "venue_series_id": "KX-SERIES-1",
            "market_type": "binary",
            "group_role": "MEMBER",
            "group_cardinality": 2,
            "group_semantics": "one_yes",
            "status": "CLOSED",
            "question_id": "Q-1",
            "neg_risk_market_id": "NRM-1",
            "neg_risk_request_id": "NRR-1",
        },
    ]
    assert outcome_rows(conn) == [
        {
            "market_id": "kalshi:KX-1",
            "outcome_index": 0,
            "label": "YES",
            "token_id": "tok-1",
            "condition_id": "0xcond-1",
        },
        {
            "market_id": "kalshi:KX-1",
            "outcome_index": 1,
            "label": "NO",
            "token_id": "tok-2",
            "condition_id": "0xcond-1",
        },
        {
            "market_id": "kalshi:KX-2",
            "outcome_index": 0,
            "label": "YES",
            "token_id": "tok-3",
            "condition_id": "0xcond-2",
        },
        {
            "market_id": "kalshi:KX-2",
            "outcome_index": 1,
            "label": "NO",
            "token_id": "tok-4",
            "condition_id": "0xcond-2",
        },
    ]
    assert count_rows(conn, "market_version") == 0


# ------------------------------------------------------------------ cardinality snapshot


def test_a_cardinality_change_updates_the_existing_market_row(
    conn: psycopg.Connection[Any],
) -> None:
    first = binary_market("KX-1", token_ids=("tok-1", "tok-2"), condition_id="0xcond-1")
    second = binary_market("KX-2", token_ids=("tok-3", "tok-4"), condition_id="0xcond-2")
    batch = IdentityBatch(venue="kalshi", events=(EVENT,), markets=(first, second))
    assert write_identity(conn, batch) == ()
    before = market_rows(conn)

    regrown_first = binary_market(
        "KX-1",
        token_ids=("tok-1", "tok-2"),
        condition_id="0xcond-1",
        group_role=GroupRole.WHOLE,
        group_cardinality=1,
        group_semantics=GroupSemantics.INDEPENDENT,
    )
    regrown_second = binary_market(
        "KX-2",
        token_ids=("tok-3", "tok-4"),
        condition_id="0xcond-2",
        group_role=GroupRole.MEMBER,
        group_cardinality=3,
        group_semantics=GroupSemantics.INDEPENDENT,
    )
    regrown = IdentityBatch(
        venue="kalshi", events=(EVENT,), markets=(regrown_first, regrown_second)
    )
    assert write_identity(conn, regrown) == ()

    assert [row["market_id"] for row in market_rows(conn)] == [row["market_id"] for row in before]
    assert table_counts(conn) == {
        "venue_series": 0,
        "venue_event": 1,
        "market": 2,
        "outcome": 4,
        "market_version": 0,
    }
    whole = one_market_row(conn, "kalshi:KX-1")
    assert whole["group_role"] == "WHOLE"
    assert whole["group_cardinality"] == 1
    assert whole["group_semantics"] == "independent"
    member = one_market_row(conn, "kalshi:KX-2")
    assert member["group_role"] == "MEMBER"
    assert member["group_cardinality"] == 3
    assert member["group_semantics"] == "independent"


# ------------------------------------------------------------------ token ownership


def test_a_token_id_owned_by_another_market_is_a_conflict_and_writes_no_row(
    conn: psycopg.Connection[Any],
) -> None:
    owner = binary_market("KX-A", token_ids=("tok-a1", "tok-a2"), condition_id="0xcond-a")
    assert (
        write_identity(conn, IdentityBatch(venue="kalshi", events=(EVENT,), markets=(owner,))) == ()
    )
    owner_row = one_market_row(conn, "kalshi:KX-A")
    owner_outcomes = outcome_rows(conn)

    claimant = binary_market("KX-B", token_ids=("tok-a1", "tok-b2"), condition_id="0xcond-b")
    conflicts = write_identity(
        conn, IdentityBatch(venue="kalshi", events=(EVENT,), markets=(claimant,))
    )

    assert len(conflicts) == 1
    conflict = conflicts[0]
    assert isinstance(conflict, UnresolvedIdentity)
    assert conflict.venue == "kalshi"
    assert conflict.venue_market_id == "KX-B"
    assert conflict.reason is IdentityReason.TOKEN_ID_CONFLICT
    assert conflict.detail
    assert "KX-A" in conflict.detail, "the conflict names the owning market"
    assert [row["market_id"] for row in market_rows(conn)] == ["kalshi:KX-A"]
    assert outcome_rows(conn) == owner_outcomes
    assert one_market_row(conn, "kalshi:KX-A") == owner_row
    assert token_owner(conn, "tok-a1") == "kalshi:KX-A"


def test_a_market_rerunning_with_its_own_token_ids_is_not_a_conflict(
    conn: psycopg.Connection[Any],
) -> None:
    owner = binary_market("KX-A", token_ids=("tok-a1", "tok-a2"), condition_id="0xcond-a")
    batch = IdentityBatch(venue="kalshi", events=(EVENT,), markets=(owner,))

    assert write_identity(conn, batch) == ()
    assert write_identity(conn, batch) == ()

    assert table_counts(conn) == {
        "venue_series": 0,
        "venue_event": 1,
        "market": 1,
        "outcome": 2,
        "market_version": 0,
    }
    assert [row["token_id"] for row in outcome_rows(conn)] == ["tok-a1", "tok-a2"]


def test_two_markets_in_one_batch_that_claim_one_token_id_conflict_the_second(
    conn: psycopg.Connection[Any],
) -> None:
    first = binary_market("KX-A", token_ids=("shared-token", "tok-a2"), condition_id="0xcond-a")
    second = binary_market("KX-B", token_ids=("shared-token", "tok-b2"), condition_id="0xcond-b")

    conflicts = write_identity(
        conn, IdentityBatch(venue="kalshi", events=(EVENT,), markets=(first, second))
    )

    assert [conflict.venue_market_id for conflict in conflicts] == ["KX-B"]
    assert conflicts[0].reason is IdentityReason.TOKEN_ID_CONFLICT
    assert "KX-A" in conflicts[0].detail
    assert [row["market_id"] for row in market_rows(conn)] == ["kalshi:KX-A"]
    assert outcome_rows(conn) == [
        {
            "market_id": "kalshi:KX-A",
            "outcome_index": 0,
            "label": "YES",
            "token_id": "shared-token",
            "condition_id": "0xcond-a",
        },
        {
            "market_id": "kalshi:KX-A",
            "outcome_index": 1,
            "label": "NO",
            "token_id": "tok-a2",
            "condition_id": "0xcond-a",
        },
    ]


def test_a_conflicting_market_does_not_block_the_other_markets_in_the_batch(
    conn: psycopg.Connection[Any],
) -> None:
    owner = binary_market("KX-A", token_ids=("tok-a1", "tok-a2"), condition_id="0xcond-a")
    assert (
        write_identity(conn, IdentityBatch(venue="kalshi", events=(EVENT,), markets=(owner,))) == ()
    )

    claimant = binary_market("KX-B", token_ids=("tok-a1", "tok-b2"), condition_id="0xcond-b")
    clean = binary_market("KX-C", token_ids=("tok-c1", "tok-c2"), condition_id="0xcond-c")
    conflicts = write_identity(
        conn, IdentityBatch(venue="kalshi", events=(EVENT,), markets=(claimant, clean))
    )

    assert [conflict.venue_market_id for conflict in conflicts] == ["KX-B"]
    assert [row["market_id"] for row in market_rows(conn)] == ["kalshi:KX-A", "kalshi:KX-C"]
    assert sorted(row["token_id"] for row in outcome_rows(conn)) == [
        "tok-a1",
        "tok-a2",
        "tok-c1",
        "tok-c2",
    ]


# ------------------------------------------------------------------ outcome helpers


def test_token_owner_returns_the_owning_market_id_or_none(conn: psycopg.Connection[Any]) -> None:
    assert token_owner(conn, "tok-a1") is None

    owner = binary_market("KX-A", token_ids=("tok-a1", "tok-a2"), condition_id="0xcond-a")
    write_identity(conn, IdentityBatch(venue="kalshi", events=(EVENT,), markets=(owner,)))

    assert token_owner(conn, "tok-a1") == "kalshi:KX-A"
    assert token_owner(conn, "tok-a2") == "kalshi:KX-A"
    assert token_owner(conn, "tok-nobody") is None


@pytest.mark.parametrize("token", ["", None])
def test_token_owner_rejects_an_empty_token_id(conn: psycopg.Connection[Any], token: Any) -> None:
    with pytest.raises(ValueError):
        token_owner(conn, token)


def test_token_owners_maps_the_claimed_tokens_it_was_asked_about(
    conn: psycopg.Connection[Any],
) -> None:
    assert token_owners(conn, []) == {}
    assert token_owners(conn, ["", ""]) == {}

    owner = binary_market("KX-A", token_ids=("tok-a1", "tok-a2"), condition_id="0xcond-a")
    other = binary_market("KX-B", token_ids=("tok-b1", "tok-b2"), condition_id="0xcond-b")
    write_identity(conn, IdentityBatch(venue="kalshi", events=(EVENT,), markets=(owner, other)))

    assert token_owners(conn, ["tok-a1", "tok-b1"]) == {
        "tok-a1": "kalshi:KX-A",
        "tok-b1": "kalshi:KX-B",
    }
    assert token_owners(conn, ["tok-a1", "tok-a1", "tok-unowned"]) == {"tok-a1": "kalshi:KX-A"}
    assert token_owners(conn, ["tok-unowned"]) == {}


def test_upsert_outcomes_rejects_an_empty_market_id(conn: psycopg.Connection[Any]) -> None:
    outcomes = (
        IdentityOutcome(index=0, label="YES"),
        IdentityOutcome(index=1, label="NO"),
    )

    with pytest.raises(ValueError):
        upsert_outcomes(conn, market_id="", outcomes=outcomes)

    assert count_rows(conn, "outcome") == 0


def test_upsert_outcomes_updates_the_row_for_the_same_market_and_index(
    conn: psycopg.Connection[Any],
) -> None:
    conn.execute(
        "INSERT INTO market (market_id, venue, venue_market_id, market_type, group_role, "
        "status) VALUES ('kalshi:KX-1', 'kalshi', 'KX-1', 'binary', 'WHOLE', 'ACTIVE')"
    )
    first = (
        IdentityOutcome(index=0, label="YES", token_id="tok-1", condition_id="0xcond-1"),
        IdentityOutcome(index=1, label="NO", token_id="tok-2", condition_id="0xcond-1"),
    )
    second = (
        IdentityOutcome(index=0, label="Up", token_id="tok-3", condition_id="0xcond-2"),
        IdentityOutcome(index=1, label="Down", token_id="tok-4", condition_id="0xcond-2"),
    )

    upsert_outcomes(conn, market_id="kalshi:KX-1", outcomes=first)
    upsert_outcomes(conn, market_id="kalshi:KX-1", outcomes=second)

    assert outcome_rows(conn) == [
        {
            "market_id": "kalshi:KX-1",
            "outcome_index": 0,
            "label": "Up",
            "token_id": "tok-3",
            "condition_id": "0xcond-2",
        },
        {
            "market_id": "kalshi:KX-1",
            "outcome_index": 1,
            "label": "Down",
            "token_id": "tok-4",
            "condition_id": "0xcond-2",
        },
    ]


# ------------------------------------------------------------------ token_conflict_detail


def test_token_conflict_detail_allows_an_owner_that_is_this_market() -> None:
    market = binary_market("KX-A", token_ids=("tok-1", "tok-2"), condition_id="0xcond")

    owners = {"tok-1": "kalshi:KX-A", "tok-2": "kalshi:KX-A"}

    assert token_conflict_detail(market, owners) is None


def test_token_conflict_detail_reports_a_foreign_owner() -> None:
    market = binary_market("KX-A", token_ids=("tok-1", "tok-2"), condition_id="0xcond")

    detail = token_conflict_detail(market, {"tok-1": "kalshi:KX-OTHER", "tok-2": None})

    assert detail is not None
    assert "tok-1" in detail
    assert "kalshi:KX-OTHER" in detail


def test_token_conflict_detail_reports_a_foreign_owner_on_the_second_outcome() -> None:
    market = binary_market("KX-A", token_ids=("tok-1", "tok-2"), condition_id="0xcond")

    detail = token_conflict_detail(market, {"tok-1": None, "tok-2": "kalshi:KX-OTHER"})

    assert detail is not None
    assert "tok-2" in detail
    assert "kalshi:KX-OTHER" in detail


def test_token_conflict_detail_reports_a_duplicate_token_inside_one_market() -> None:
    market = binary_market("KX-A", token_ids=("tok-1", "tok-1"), condition_id="0xcond")

    detail = token_conflict_detail(market, {})

    assert detail is not None
    assert "tok-1" in detail
    assert "twice" in detail


def test_token_conflict_detail_ignores_null_token_ids() -> None:
    market = binary_market("KX-A")

    assert [outcome.token_id for outcome in market.outcomes] == [None, None]
    assert token_conflict_detail(market, {"tok-1": "kalshi:KX-OTHER"}) is None


def test_token_conflict_detail_accepts_unowned_tokens() -> None:
    market = binary_market("KX-A", token_ids=("tok-1", "tok-2"), condition_id="0xcond")

    assert token_conflict_detail(market, {}) is None
    assert token_conflict_detail(market, {"tok-1": None, "tok-2": None}) is None


# ------------------------------------------------------------------ atomicity


def test_a_batch_whose_market_collides_on_venue_venue_market_id_commits_nothing(
    conn: psycopg.Connection[Any],
) -> None:
    conn.execute(
        "INSERT INTO market (market_id, venue, venue_market_id, market_type, group_role, "
        "status) VALUES ('kalshi:KX-1', 'kalshi', 'KX-1', 'binary', 'WHOLE', 'ACTIVE')"
    )
    before_counts = table_counts(conn)
    before_markets = market_rows(conn)
    assert [row["market_id"] for row in before_markets] == ["kalshi:KX-1"]

    series = VenueSeriesIdentity(venue="kalshi", venue_id="KX-SERIES-9", title="Doomed series")
    event = VenueEventIdentity(venue="kalshi", venue_id="KX-EVT-9", title="Doomed event")
    clean = binary_market(
        "A",
        group_role=GroupRole.WHOLE,
        group_cardinality=1,
        group_semantics=GroupSemantics.INDEPENDENT,
    )
    collider = binary_market(
        "OTHER",
        market_id="kalshi:OTHER",
        venue_market_id="KX-1",
        group_role=GroupRole.WHOLE,
        group_cardinality=1,
        group_semantics=GroupSemantics.INDEPENDENT,
    )
    assert [clean.market_id, collider.market_id] == ["kalshi:A", "kalshi:OTHER"]

    with pytest.raises(psycopg.errors.UniqueViolation) as rejected:
        write_identity(
            conn,
            IdentityBatch(
                venue="kalshi",
                series=(series,),
                events=(event,),
                markets=(clean, collider),
            ),
        )

    assert rejected.value.sqlstate == "23505"
    assert rejected.value.diag.constraint_name == "uq_market_venue_venue_market_id"
    assert table_counts(conn) == before_counts
    assert market_rows(conn) == before_markets
    assert rows(conn, "SELECT venue, venue_id FROM venue_series") == []
    assert rows(conn, "SELECT venue, venue_id FROM venue_event") == []
    assert outcome_rows(conn) == []

    # The failed transaction rolled back cleanly: the same connection still accepts a write.
    surviving = binary_market(
        "KX-NEW",
        venue_event_id="KX-EVT-9",
        group_role=GroupRole.WHOLE,
        group_cardinality=1,
        group_semantics=GroupSemantics.INDEPENDENT,
    )
    assert (
        write_identity(
            conn,
            IdentityBatch(
                venue="kalshi",
                series=(series,),
                events=(event,),
                markets=(surviving,),
            ),
        )
        == ()
    )
    assert [row["market_id"] for row in market_rows(conn)] == ["kalshi:KX-1", "kalshi:KX-NEW"]
    assert rows(conn, "SELECT venue_id FROM venue_series ORDER BY venue_id") == [
        {"venue_id": "KX-SERIES-9"}
    ]


# ------------------------------------------------------------------ savepoint token conflict

RACE_SIDES = ("A", "B")
RACE_ITERATIONS = 4
RERUN_ITERATIONS = 2
BARRIER_TIMEOUT_S = 15.0


def race_batch(side: str, shared_token: str, *, clean_first: bool) -> IdentityBatch:
    """One session's batch: a market claiming `shared_token` plus a clean sibling market.

    Each side carries its own series and event, because a shared venue_event upsert would lock
    the row and serialise the two batches before either reached the token check. `clean_first`
    puts the clean market on both sides of the savepoint rollback across the two sessions.
    """
    series = VenueSeriesIdentity(venue="kalshi", venue_id=f"KX-RACE-SERIES-{side}", title=side)
    event = VenueEventIdentity(
        venue="kalshi",
        venue_id=f"KX-RACE-EVT-{side}",
        series_id=series.venue_id,
        title=side,
    )
    claimant = binary_market(
        f"RACE-{side}-CONFLICT",
        venue_event_id=event.venue_id,
        venue_series_id=series.venue_id,
        group_role=GroupRole.WHOLE,
        group_cardinality=1,
        group_semantics=GroupSemantics.INDEPENDENT,
        token_ids=(shared_token, f"tok-{side}-own"),
        condition_id=f"0xcond-race-{side}-conflict",
    )
    clean = binary_market(
        f"RACE-{side}-CLEAN",
        venue_event_id=event.venue_id,
        venue_series_id=series.venue_id,
        group_role=GroupRole.WHOLE,
        group_cardinality=1,
        group_semantics=GroupSemantics.INDEPENDENT,
        token_ids=(f"tok-{side}-clean-1", f"tok-{side}-clean-2"),
        condition_id=f"0xcond-race-{side}-clean",
    )
    markets = (clean, claimant) if clean_first else (claimant, clean)
    return IdentityBatch(venue="kalshi", series=(series,), events=(event,), markets=markets)


def rerun_batch(side: str, shared_token: str) -> IdentityBatch:
    """One session's batch for a rerun of the same market and tokens under its own event."""
    series = VenueSeriesIdentity(venue="kalshi", venue_id=f"KX-RERUN-SERIES-{side}", title=side)
    event = VenueEventIdentity(
        venue="kalshi",
        venue_id=f"KX-RERUN-EVT-{side}",
        series_id=series.venue_id,
        title=side,
    )
    market = binary_market(
        "RACE-SHARED",
        venue_event_id=event.venue_id,
        venue_series_id=series.venue_id,
        group_role=GroupRole.WHOLE,
        group_cardinality=1,
        group_semantics=GroupSemantics.INDEPENDENT,
        token_ids=(shared_token, "tok-shared-no"),
        condition_id="0xcond-shared",
    )
    return IdentityBatch(venue="kalshi", series=(series,), events=(event,), markets=(market,))


def run_two_sessions(
    database: ScratchDatabase,
    monkeypatch: pytest.MonkeyPatch,
    fenced_token: str,
    batches: dict[str, IdentityBatch],
) -> dict[str, tuple[UnresolvedIdentity, ...] | Exception]:
    """Run one session per side, fenced so both finish the pre-check read before either inserts."""
    barrier = threading.Barrier(len(batches), timeout=BARRIER_TIMEOUT_S)
    real_token_owner = outcome_store.token_owner
    waited: set[int] = set()
    lock = threading.Lock()

    def fenced_token_owner(db: psycopg.Connection[Any], token_id: str) -> str | None:
        owner = real_token_owner(db, token_id)
        if token_id == fenced_token:
            with lock:
                first_visit = threading.get_ident() not in waited
                waited.add(threading.get_ident())
            if first_visit:
                # The post-rollback lookup calls `token_owners`, so it never reaches this fence.
                barrier.wait()
        return owner

    monkeypatch.setattr(outcome_store, "token_owner", fenced_token_owner)
    results: dict[str, tuple[UnresolvedIdentity, ...] | Exception] = {}

    def worker(side: str) -> None:
        try:
            with database.connection(autocommit=True) as session:
                results[side] = write_identity(session, batches[side])
        except Exception as exc:
            results[side] = exc

    threads = [threading.Thread(target=worker, args=(side,)) for side in batches]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=BARRIER_TIMEOUT_S * 2)
    assert not [thread for thread in threads if thread.is_alive()], (
        f"a session did not finish: {results!r}"
    )
    return results


@pytest.mark.parametrize("iteration", range(RACE_ITERATIONS))
def test_two_sessions_claiming_one_token_id_conflict_the_loser_and_commit_the_rest(
    conn: psycopg.Connection[Any],
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
    iteration: int,
) -> None:
    database: ScratchDatabase = request.getfixturevalue("scratch_db")
    shared_token = f"tok-race-{iteration}"
    results = run_two_sessions(
        database,
        monkeypatch,
        shared_token,
        {side: race_batch(side, shared_token, clean_first=side == "A") for side in RACE_SIDES},
    )

    for side, result in results.items():
        assert not isinstance(result, Exception), f"session {side} raised {result!r}"
    winners = [side for side in RACE_SIDES if results[side] == ()]
    losers = [side for side in RACE_SIDES if side not in winners]
    assert len(winners) == 1, f"expected exactly one winner, got {results!r}"
    winner, loser = winners[0], losers[0]

    conflicts = results[loser]
    assert isinstance(conflicts, tuple)
    assert len(conflicts) == 1, f"the losing market must conflict once, got {conflicts!r}"
    conflict = conflicts[0]
    assert isinstance(conflict, UnresolvedIdentity)
    assert conflict.venue == "kalshi"
    assert conflict.venue_market_id == f"RACE-{loser}-CONFLICT"
    assert conflict.reason is IdentityReason.TOKEN_ID_CONFLICT
    winner_market_id = f"kalshi:RACE-{winner}-CONFLICT"
    assert winner_market_id in conflict.detail, "the conflict names the winning market_id"
    assert shared_token in conflict.detail

    assert [row["market_id"] for row in market_rows(conn)] == sorted(
        [winner_market_id, f"kalshi:RACE-{winner}-CLEAN", f"kalshi:RACE-{loser}-CLEAN"]
    )
    assert [
        row for row in outcome_rows(conn) if row["market_id"] == f"kalshi:RACE-{loser}-CONFLICT"
    ] == []
    assert token_owner(conn, shared_token) == winner_market_id
    assert sorted(row["token_id"] for row in outcome_rows(conn)) == sorted(
        [
            shared_token,
            f"tok-{winner}-own",
            f"tok-{winner}-clean-1",
            f"tok-{winner}-clean-2",
            f"tok-{loser}-clean-1",
            f"tok-{loser}-clean-2",
        ]
    )
    assert sorted(row["venue_id"] for row in rows(conn, "SELECT venue_id FROM venue_event")) == [
        "KX-RACE-EVT-A",
        "KX-RACE-EVT-B",
    ]
    assert sorted(row["venue_id"] for row in rows(conn, "SELECT venue_id FROM venue_series")) == [
        "KX-RACE-SERIES-A",
        "KX-RACE-SERIES-B",
    ]
    assert table_counts(conn) == {
        "venue_series": 2,
        "venue_event": 2,
        "market": 3,
        "outcome": 6,
        "market_version": 0,
    }


@pytest.mark.parametrize("iteration", range(RERUN_ITERATIONS))
def test_two_sessions_rerunning_one_market_with_its_own_tokens_report_no_conflict(
    conn: psycopg.Connection[Any],
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
    iteration: int,
) -> None:
    """A concurrent rerun of one market is idempotent, as the sequential rerun is.

    Regression probe for a defect outside both token-conflict fixes: `ON CONFLICT (market_id)`
    does not arbitrate a concurrent conflict on `uq_market_venue_venue_market_id`, so the loser
    raises `UniqueViolation` and its whole batch rolls back.
    """
    database: ScratchDatabase = request.getfixturevalue("scratch_db")
    shared_token = f"tok-rerun-{iteration}"
    results = run_two_sessions(
        database,
        monkeypatch,
        shared_token,
        {side: rerun_batch(side, shared_token) for side in RACE_SIDES},
    )

    assert results == {side: () for side in RACE_SIDES}
    assert [row["market_id"] for row in market_rows(conn)] == ["kalshi:RACE-SHARED"]
    assert sorted(row["token_id"] for row in outcome_rows(conn)) == sorted(
        [shared_token, "tok-shared-no"]
    )
    assert token_owner(conn, shared_token) == "kalshi:RACE-SHARED"


def test_a_token_conflict_only_the_index_sees_is_reported_against_the_owner(
    conn: psycopg.Connection[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    owner = binary_market(
        "KX-OWN",
        group_role=GroupRole.WHOLE,
        group_cardinality=1,
        group_semantics=GroupSemantics.INDEPENDENT,
        token_ids=("tok-owned", "tok-owned-2"),
        condition_id="0xcond-own",
    )
    write_identity(conn, IdentityBatch(venue="kalshi", events=(EVENT,), markets=(owner,)))
    # A stale pre-check read: only the unique index rejects the claimant's write.
    monkeypatch.setattr(outcome_store, "token_owner", lambda db, token_id: None)

    claimant = binary_market(
        "KX-LATE", token_ids=("tok-owned", "tok-late-2"), condition_id="0xcond-late"
    )
    clean = binary_market(
        "KX-CLEAN", token_ids=("tok-clean-1", "tok-clean-2"), condition_id="0xcond-clean"
    )

    conflicts = write_identity(
        conn, IdentityBatch(venue="kalshi", events=(EVENT,), markets=(claimant, clean))
    )

    assert [conflict.venue_market_id for conflict in conflicts] == ["KX-LATE"]
    assert conflicts[0].reason is IdentityReason.TOKEN_ID_CONFLICT
    assert "kalshi:KX-OWN" in conflicts[0].detail
    assert [row["market_id"] for row in market_rows(conn)] == ["kalshi:KX-CLEAN", "kalshi:KX-OWN"]
    assert [row["market_id"] for row in outcome_rows(conn)] == [
        "kalshi:KX-CLEAN",
        "kalshi:KX-CLEAN",
        "kalshi:KX-OWN",
        "kalshi:KX-OWN",
    ]
    assert token_owner(conn, "tok-owned") == "kalshi:KX-OWN"


def test_a_market_with_a_duplicate_token_id_that_the_pre_check_missed_is_a_conflict(
    conn: psycopg.Connection[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(outcome_store, "token_owner", lambda db, token_id: None)
    duplicate = binary_market("KX-DUP", token_ids=("tok-dup", "tok-dup"), condition_id="0xcond-dup")

    conflicts = write_identity(conn, IdentityBatch(venue="kalshi", markets=(duplicate,)))

    assert [conflict.venue_market_id for conflict in conflicts] == ["KX-DUP"]
    assert conflicts[0].reason is IdentityReason.TOKEN_ID_CONFLICT
    assert "tok-dup" in conflicts[0].detail
    assert table_counts(conn) == {
        "venue_series": 0,
        "venue_event": 0,
        "market": 0,
        "outcome": 0,
        "market_version": 0,
    }


def test_a_savepoint_token_conflict_does_not_excuse_a_later_market_collision(
    conn: psycopg.Connection[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    conn.execute(
        "INSERT INTO market (market_id, venue, venue_market_id, market_type, group_role, "
        "status) VALUES ('kalshi:KX-1', 'kalshi', 'KX-1', 'binary', 'WHOLE', 'ACTIVE')"
    )
    owner = binary_market(
        "KX-OWN",
        group_role=GroupRole.WHOLE,
        group_cardinality=1,
        group_semantics=GroupSemantics.INDEPENDENT,
        token_ids=("tok-owned", "tok-owned-2"),
        condition_id="0xcond-own",
    )
    write_identity(conn, IdentityBatch(venue="kalshi", events=(EVENT,), markets=(owner,)))
    before_counts = table_counts(conn)
    before_markets = market_rows(conn)
    monkeypatch.setattr(outcome_store, "token_owner", lambda db, token_id: None)

    series = VenueSeriesIdentity(venue="kalshi", venue_id="KX-DOOMED-SERIES", title="Doomed")
    event = VenueEventIdentity(
        venue="kalshi", venue_id="KX-DOOMED-EVT", series_id="KX-DOOMED-SERIES", title="Doomed"
    )
    claimant = binary_market(
        "DOOMED-CONFLICT",
        venue_event_id=event.venue_id,
        venue_series_id=series.venue_id,
        group_role=GroupRole.WHOLE,
        group_cardinality=1,
        group_semantics=GroupSemantics.INDEPENDENT,
        token_ids=("tok-owned", "tok-doomed-own"),
        condition_id="0xcond-doomed",
    )
    collider = binary_market(
        "OTHER",
        market_id="kalshi:OTHER",
        venue_market_id="KX-1",
        venue_event_id=event.venue_id,
        venue_series_id=series.venue_id,
        group_role=GroupRole.WHOLE,
        group_cardinality=1,
        group_semantics=GroupSemantics.INDEPENDENT,
        condition_id="0xcond-other",
    )

    with pytest.raises(psycopg.errors.UniqueViolation) as rejected:
        write_identity(
            conn,
            IdentityBatch(
                venue="kalshi", series=(series,), events=(event,), markets=(claimant, collider)
            ),
        )

    assert rejected.value.sqlstate == "23505"
    assert rejected.value.diag.constraint_name == "uq_market_venue_venue_market_id"
    assert table_counts(conn) == before_counts
    assert market_rows(conn) == before_markets
    assert rows(conn, "SELECT venue_id FROM venue_event ORDER BY venue_id") == [
        {"venue_id": "KX-EVT-1"}
    ]
    assert rows(conn, "SELECT venue_id FROM venue_series") == []
    assert token_owner(conn, "tok-owned") == "kalshi:KX-OWN"
