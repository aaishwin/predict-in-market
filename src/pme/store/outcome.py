from collections.abc import Mapping, Sequence
from typing import Any, Final, LiteralString

import psycopg
from psycopg.rows import dict_row

from pme.contracts.identity import IdentityOutcome

_UPSERT: Final = (
    "INSERT INTO outcome (market_id, outcome_index, label, token_id, condition_id) "
    "VALUES (%(market_id)s, %(outcome_index)s, %(label)s, %(token_id)s, %(condition_id)s) "
    "ON CONFLICT (market_id, outcome_index) DO UPDATE SET label = EXCLUDED.label, "
    "token_id = EXCLUDED.token_id, condition_id = EXCLUDED.condition_id"
)

_TOKEN_OWNERS: Final = "SELECT token_id, market_id FROM outcome WHERE token_id = ANY(%(token_ids)s)"

TOKEN_ID_UNIQUE_INDEX: Final = "uq_outcome_token_id"


def query(
    conn: psycopg.Connection[Any], statement: LiteralString, params: Mapping[str, object]
) -> list[dict[str, Any]]:
    # pi-lens-ignore: python-sql-injection
    return conn.cursor(row_factory=dict_row).execute(statement, params).fetchall()


def execute(
    conn: psycopg.Connection[Any], statement: LiteralString, params: Mapping[str, object]
) -> None:
    # pi-lens-ignore: python-sql-injection
    conn.cursor(row_factory=dict_row).execute(statement, params)


def upsert_outcomes(
    conn: psycopg.Connection[Any], *, market_id: str, outcomes: Sequence[IdentityOutcome]
) -> None:
    if not market_id:
        raise ValueError("market_id must be non-empty")
    for outcome in outcomes:
        params: dict[str, object] = {
            "market_id": market_id,
            "outcome_index": outcome.index,
            "label": outcome.label,
            "token_id": outcome.token_id,
            "condition_id": outcome.condition_id,
        }
        execute(conn, _UPSERT, params)


def token_owners(conn: psycopg.Connection[Any], token_ids: Sequence[str]) -> dict[str, str]:
    """Map each claimed token id among `token_ids` to the market that owns it."""
    wanted = [token_id for token_id in token_ids if token_id]
    if not wanted:
        return {}
    rows = query(conn, _TOKEN_OWNERS, {"token_ids": wanted})
    return {str(row["token_id"]): str(row["market_id"]) for row in rows}


def token_owner(conn: psycopg.Connection[Any], token_id: str) -> str | None:
    if not token_id:
        raise ValueError("token_id must be non-empty")
    return token_owners(conn, (token_id,)).get(token_id)
