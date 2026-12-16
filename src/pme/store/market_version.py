from collections.abc import Mapping
from enum import StrEnum
from typing import Any, Final, LiteralString

import psycopg
from psycopg.rows import dict_row

from pme.contracts import MarketVersion

_MARKET_EXISTS: Final[LiteralString] = "SELECT 1 FROM market WHERE market_id = %(market_id)s"
_SELECT_OPEN: Final[LiteralString] = (
    "SELECT version_id, claim_hash, "
    "(lower(valid) < TIMESTAMPTZ 'epoch' + %(ts_recv_ms)s * INTERVAL '1 millisecond') "
    "AS closable FROM market_version WHERE market_id = %(market_id)s "
    "AND upper_inf(valid) FOR UPDATE"
)
_INSERT: Final[LiteralString] = (
    "INSERT INTO market_version (market_id, valid, clause_hash, claim_hash, market_type, "
    "group_role, comparator, threshold_micros, cap_threshold_micros, deadline_ms, "
    "time_basis, tick_micros, "
    "settlement_authority, settlement_authority_proxied, rules_primary, rules_secondary) "
    "VALUES (%(market_id)s, tstzrange(TIMESTAMPTZ 'epoch' + %(ts_recv_ms)s "
    "* INTERVAL '1 millisecond', NULL, '[)'), %(clause_hash)s, "
    "%(claim_hash)s, %(market_type)s, %(group_role)s, %(comparator)s, "
    "%(threshold_micros)s, %(cap_threshold_micros)s, %(deadline_ms)s, %(time_basis)s, "
    "%(tick_micros)s, "
    "%(settlement_authority)s, %(settlement_authority_proxied)s, %(rules_primary)s, "
    "%(rules_secondary)s)"
)
_CLOSE: Final[LiteralString] = (
    "UPDATE market_version SET valid = tstzrange(lower(valid), "
    "TIMESTAMPTZ 'epoch' + %(ts_recv_ms)s * INTERVAL '1 millisecond', '[)') "
    "WHERE version_id = %(version_id)s"
)
_UPDATE_IN_PLACE: Final[LiteralString] = (
    "UPDATE market_version SET clause_hash = %(clause_hash)s, claim_hash = %(claim_hash)s, "
    "market_type = %(market_type)s, group_role = %(group_role)s, "
    "comparator = %(comparator)s, threshold_micros = %(threshold_micros)s, "
    "cap_threshold_micros = %(cap_threshold_micros)s, "
    "deadline_ms = %(deadline_ms)s, time_basis = %(time_basis)s, "
    "tick_micros = %(tick_micros)s, settlement_authority = %(settlement_authority)s, "
    "settlement_authority_proxied = %(settlement_authority_proxied)s, "
    "rules_primary = %(rules_primary)s, rules_secondary = %(rules_secondary)s "
    "WHERE version_id = %(version_id)s"
)


class VersionWrite(StrEnum):
    INSERTED = "INSERTED"
    UNCHANGED = "UNCHANGED"
    IDENTITY_UNRESOLVED = "IDENTITY_UNRESOLVED"


def query(
    conn: psycopg.Connection[Any], statement: LiteralString, params: Mapping[str, object]
) -> list[dict[str, Any]]:
    # pi-lens-ignore: python-sql-injection
    return conn.cursor(row_factory=dict_row).execute(statement, params).fetchall()


def execute(
    conn: psycopg.Connection[Any], statement: LiteralString, params: Mapping[str, object]
) -> None:
    # pi-lens-ignore: python-sql-injection
    conn.cursor().execute(statement, params)


def version_params(
    version: MarketVersion, *, claim_hash: str, clause_hash: str
) -> dict[str, object]:
    return {
        "clause_hash": clause_hash,
        "claim_hash": claim_hash,
        "market_type": version.market_type,
        "group_role": version.group_role.value,
        "comparator": version.comparator.value,
        "threshold_micros": version.threshold_micros,
        "cap_threshold_micros": version.cap_threshold_micros,
        "deadline_ms": version.deadline_ms,
        "time_basis": version.time_basis,
        "tick_micros": version.tick_micros,
        "settlement_authority": version.settlement_authority,
        "settlement_authority_proxied": version.settlement_authority_proxied,
        "rules_primary": version.rules_primary,
        "rules_secondary": version.rules_secondary,
    }


def write_market_version(
    conn: psycopg.Connection[Any],
    *,
    market_id: str,
    version: MarketVersion,
    claim_hash: str,
    clause_hash: str,
    ts_recv_ms: int,
) -> VersionWrite:
    """Record the frame's market version, closing the open row when the claim changed.

    `valid` is keyed on the frame's `ts_recv_ms`. A missing `market` row is reported as
    `IDENTITY_UNRESOLVED` without writing anything; the caller owns the dead-letter row.
    """
    params = version_params(version, claim_hash=claim_hash, clause_hash=clause_hash)
    params["market_id"] = market_id
    params["ts_recv_ms"] = ts_recv_ms
    with conn.transaction():
        if not query(conn, _MARKET_EXISTS, {"market_id": market_id}):
            return VersionWrite.IDENTITY_UNRESOLVED
        open_rows = query(conn, _SELECT_OPEN, {"market_id": market_id, "ts_recv_ms": ts_recv_ms})
        if not open_rows:
            execute(conn, _INSERT, params)
            return VersionWrite.INSERTED
        open_row = open_rows[0]
        if open_row["claim_hash"] == claim_hash:
            return VersionWrite.UNCHANGED
        if not open_row["closable"]:
            # A frame at or before the open row's start cannot close it without a degenerate
            # range, so the version columns are rewritten in place and `valid` stays put.
            params["version_id"] = open_row["version_id"]
            execute(conn, _UPDATE_IN_PLACE, params)
            return VersionWrite.INSERTED
        execute(conn, _CLOSE, {"version_id": open_row["version_id"], "ts_recv_ms": ts_recv_ms})
        execute(conn, _INSERT, params)
        return VersionWrite.INSERTED
