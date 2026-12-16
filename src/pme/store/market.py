from collections.abc import Mapping
from typing import Any, Final, LiteralString

import psycopg

from pme.contracts.identity import (
    IdentityBatch,
    IdentityReason,
    MarketIdentity,
    UnresolvedIdentity,
    VenueEventIdentity,
    VenueSeriesIdentity,
)
from pme.store import outcome

_UPSERT_SERIES: Final = (
    "INSERT INTO venue_series (venue, venue_id, title, category, frequency, market_type) "
    "VALUES (%(venue)s, %(venue_id)s, %(title)s, %(category)s, %(frequency)s, "
    "%(market_type)s) "
    "ON CONFLICT (venue, venue_id) DO UPDATE SET title = EXCLUDED.title, "
    "category = EXCLUDED.category, frequency = EXCLUDED.frequency, "
    "market_type = EXCLUDED.market_type"
)

_UPSERT_EVENT: Final = (
    "INSERT INTO venue_event (venue, venue_id, series_id, title, category, enable_neg_risk, "
    "neg_risk_augmented, mutually_exclusive, collateral_return_type) "
    "VALUES (%(venue)s, %(venue_id)s, %(series_id)s, %(title)s, %(category)s, "
    "%(enable_neg_risk)s, %(neg_risk_augmented)s, %(mutually_exclusive)s, "
    "%(collateral_return_type)s) "
    "ON CONFLICT (venue, venue_id) DO UPDATE SET series_id = EXCLUDED.series_id, "
    "title = EXCLUDED.title, category = EXCLUDED.category, "
    "enable_neg_risk = EXCLUDED.enable_neg_risk, "
    "neg_risk_augmented = EXCLUDED.neg_risk_augmented, "
    "mutually_exclusive = EXCLUDED.mutually_exclusive, "
    "collateral_return_type = EXCLUDED.collateral_return_type"
)

_UPSERT_MARKET: Final = (
    "INSERT INTO market (market_id, venue, venue_market_id, venue_event_id, venue_series_id, "
    "market_type, group_role, group_cardinality, group_semantics, status, question_id, "
    "neg_risk_market_id, neg_risk_request_id) "
    "VALUES (%(market_id)s, %(venue)s, %(venue_market_id)s, %(venue_event_id)s, "
    "%(venue_series_id)s, %(market_type)s, %(group_role)s, %(group_cardinality)s, "
    "%(group_semantics)s, %(status)s, %(question_id)s, %(neg_risk_market_id)s, "
    "%(neg_risk_request_id)s) "
    "ON CONFLICT (market_id) DO UPDATE SET venue = EXCLUDED.venue, "
    "venue_market_id = EXCLUDED.venue_market_id, venue_event_id = EXCLUDED.venue_event_id, "
    "venue_series_id = EXCLUDED.venue_series_id, market_type = EXCLUDED.market_type, "
    "group_role = EXCLUDED.group_role, group_cardinality = EXCLUDED.group_cardinality, "
    "group_semantics = EXCLUDED.group_semantics, status = EXCLUDED.status, "
    "question_id = EXCLUDED.question_id, neg_risk_market_id = EXCLUDED.neg_risk_market_id, "
    "neg_risk_request_id = EXCLUDED.neg_risk_request_id, updated_at = now()"
)

MARKET_VENUE_UNIQUE_INDEX: Final = "uq_market_venue_venue_market_id"


def execute(
    conn: psycopg.Connection[Any], statement: LiteralString, params: Mapping[str, object]
) -> None:
    # pi-lens-ignore: python-sql-injection
    conn.cursor().execute(statement, params)


def _write_series(conn: psycopg.Connection[Any], series: VenueSeriesIdentity) -> None:
    params: dict[str, object] = {
        "venue": series.venue,
        "venue_id": series.venue_id,
        "title": series.title,
        "category": series.category,
        "frequency": series.frequency,
        "market_type": series.market_type,
    }
    execute(conn, _UPSERT_SERIES, params)


def _write_event(conn: psycopg.Connection[Any], event: VenueEventIdentity) -> None:
    params: dict[str, object] = {
        "venue": event.venue,
        "venue_id": event.venue_id,
        "series_id": event.series_id,
        "title": event.title,
        "category": event.category,
        "enable_neg_risk": event.enable_neg_risk,
        "neg_risk_augmented": event.neg_risk_augmented,
        "mutually_exclusive": event.mutually_exclusive,
        "collateral_return_type": event.collateral_return_type,
    }
    execute(conn, _UPSERT_EVENT, params)


def _write_market(conn: psycopg.Connection[Any], market: MarketIdentity) -> None:
    params: dict[str, object] = {
        "market_id": market.market_id,
        "venue": market.venue,
        "venue_market_id": market.venue_market_id,
        "venue_event_id": market.venue_event_id,
        "venue_series_id": market.venue_series_id,
        "market_type": market.market_type,
        "group_role": market.group_role.value,
        "group_cardinality": market.group_cardinality,
        "group_semantics": market.group_semantics.value,
        "status": market.status.value,
        "question_id": market.question_id,
        "neg_risk_market_id": market.neg_risk_market_id,
        "neg_risk_request_id": market.neg_risk_request_id,
    }
    execute(conn, _UPSERT_MARKET, params)


def token_conflict_detail(market: MarketIdentity, owners: Mapping[str, str | None]) -> str | None:
    """Pure rule: the first token id in this market's outcomes that it may not claim.

    Returns the detail text for a `TOKEN_ID_CONFLICT` row, or None when every token id
    is either unowned, owned by this same market (a repeat run), or absent.
    """
    seen: set[str] = set()
    for outcome_row in market.outcomes:
        token_id = outcome_row.token_id
        if token_id is None:
            continue
        if token_id in seen:
            return f"{market.venue_market_id}: token id {token_id} appears twice in its outcomes"
        owner = owners.get(token_id)
        if owner is not None and owner != market.market_id:
            return f"{market.venue_market_id}: token id {token_id} is already claimed by {owner}"
        seen.add(token_id)
    return None


def _token_conflict_record(market: MarketIdentity, detail: str) -> UnresolvedIdentity:
    return UnresolvedIdentity(
        venue=market.venue,
        venue_market_id=market.venue_market_id,
        reason=IdentityReason.TOKEN_ID_CONFLICT,
        detail=detail,
    )


def _token_conflict(
    conn: psycopg.Connection[Any], market: MarketIdentity
) -> UnresolvedIdentity | None:
    owners: dict[str, str | None] = {}
    for outcome_row in market.outcomes:
        token_id = outcome_row.token_id
        if token_id is not None:
            owners[token_id] = outcome.token_owner(conn, token_id)
    detail = token_conflict_detail(market, owners)
    if detail is None:
        return None
    return _token_conflict_record(market, detail)


def _concurrent_token_conflict(
    conn: psycopg.Connection[Any], market: MarketIdentity
) -> UnresolvedIdentity:
    # The savepoint rolled back, so the winner's row is visible to this fresh read.
    owners = outcome.token_owners(
        conn, [row.token_id for row in market.outcomes if row.token_id is not None]
    )
    detail = token_conflict_detail(market, owners) or (
        f"{market.venue_market_id}: a token id was claimed by another market concurrently"
    )
    return _token_conflict_record(market, detail)


def _write_market_with_outcomes(conn: psycopg.Connection[Any], market: MarketIdentity) -> None:
    with conn.transaction():
        _write_market(conn, market)
        outcome.upsert_outcomes(conn, market_id=market.market_id, outcomes=market.outcomes)


def _write_market_or_report_conflict(
    conn: psycopg.Connection[Any], market: MarketIdentity
) -> UnresolvedIdentity | None:
    try:
        _write_market_with_outcomes(conn, market)
        return None
    except psycopg.errors.UniqueViolation as exc:
        constraint = exc.diag.constraint_name
        if constraint == outcome.TOKEN_ID_UNIQUE_INDEX:
            return _concurrent_token_conflict(conn, market)
        if constraint != MARKET_VENUE_UNIQUE_INDEX:
            raise
    # The rejected rival insert has committed and is visible, so this retry's
    # ON CONFLICT (market_id) updates that row; any further violation is a real conflict.
    try:
        _write_market_with_outcomes(conn, market)
        return None
    except psycopg.errors.UniqueViolation as exc:
        if exc.diag.constraint_name != outcome.TOKEN_ID_UNIQUE_INDEX:
            raise
        return _concurrent_token_conflict(conn, market)


def write_identity(
    conn: psycopg.Connection[Any], batch: IdentityBatch
) -> tuple[UnresolvedIdentity, ...]:
    """Write one resolver batch atomically; return the markets skipped on token conflicts.

    One transaction covers every row, so a caller that opens the connection with
    autocommit=True still gets all-or-nothing. A market whose token id is already owned by
    another market is skipped instead of raising on the partial unique index. A token id
    claimed by a concurrent session is caught on the index inside a savepoint around that
    market's write, so only that market is reported as a conflict and the rest of the batch
    still commits. A concurrent rerun of the same market retries once on the venue key
    conflict and updates the committed row in place.
    """
    conflicts: list[UnresolvedIdentity] = []
    with conn.transaction():
        for series in batch.series:
            _write_series(conn, series)
        for event in batch.events:
            _write_event(conn, event)
        for market in batch.markets:
            conflict = _token_conflict(conn, market)
            if conflict is not None:
                conflicts.append(conflict)
                continue
            conflict = _write_market_or_report_conflict(conn, market)
            if conflict is not None:
                conflicts.append(conflict)
    return tuple(conflicts)
