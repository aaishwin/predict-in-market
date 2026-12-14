from collections.abc import Sequence
from typing import Final

import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.dialects.postgresql import TSTZRANGE

from pme.contracts.enums import (
    BookSource,
    BookStatus,
    Comparator,
    GroupRole,
    MarketStatus,
    QtyBasis,
    ReasonCode,
)
from pme.store.partitions import is_partition_child as is_partition_child

__all__ = ["MARKET_VERSION_NO_OVERLAP", "is_partition_child", "metadata"]

NAMING_CONVENTION: Final[dict[str, str]] = {
    "ix": "ix_%(table_name)s_%(column_0_N_name)s",
    "uq": "uq_%(table_name)s_%(column_0_N_name)s",
    "ck": "ck_%(table_name)s_%(column_0_N_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}

metadata: Final[sa.MetaData] = sa.MetaData(naming_convention=NAMING_CONVENTION)

_TIME_BASES: Final[tuple[str, ...]] = ("instant", "close_of_period")
_TAKER_SIDES: Final[tuple[str, ...]] = ("buy", "sell")
_AGE_BASES: Final[tuple[str, ...]] = ("VENUE", "RECEIVE")

_BINARY_PAYOUTS = 2
_MICROS_PER_SHARE = 1_000_000
_SHA256_HEX = "^[0-9a-f]{64}$"


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _in_list(values: Sequence[str]) -> str:
    return ", ".join(_literal(value) for value in values)


def _add_check(table: sa.Table, name: str, condition: str) -> None:
    table.append_constraint(sa.CheckConstraint(condition, name=name))


def _add_enum_check(table: sa.Table, column: str, values: Sequence[str]) -> None:
    _add_check(table, f"{table.name}_{column}_check", f"{column} IN ({_in_list(values)})")


def _add_range_check(table: sa.Table, column: str, low: int, high: int) -> None:
    _add_check(table, f"{table.name}_{column}_check", f"{column} BETWEEN {low} AND {high}")


def _add_non_negative_check(table: sa.Table, column: str) -> None:
    _add_check(table, f"{table.name}_{column}_check", f"{column} >= 0")


def _now() -> sa.TextClause:
    return sa.text("now()")


sa.Table(
    "venue_series",
    metadata,
    sa.Column("venue", sa.Text, nullable=False),
    sa.Column("venue_id", sa.Text, nullable=False),
    sa.Column("title", sa.Text, nullable=False, server_default=sa.text("''")),
    sa.Column("category", sa.Text),
    sa.Column("frequency", sa.Text),
    sa.Column("market_type", sa.Text),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
    sa.PrimaryKeyConstraint("venue", "venue_id", name="pk_venue_series"),
)

sa.Table(
    "venue_event",
    metadata,
    sa.Column("venue", sa.Text, nullable=False),
    sa.Column("venue_id", sa.Text, nullable=False),
    sa.Column("series_id", sa.Text),
    sa.Column("title", sa.Text, nullable=False, server_default=sa.text("''")),
    sa.Column("category", sa.Text),
    sa.Column("open_ts_ms", sa.BigInteger),
    sa.Column("close_ts_ms", sa.BigInteger),
    sa.Column("status", sa.Text),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
    sa.PrimaryKeyConstraint("venue", "venue_id", name="pk_venue_event"),
)

market = sa.Table(
    "market",
    metadata,
    sa.Column("market_id", sa.Text, primary_key=True),
    sa.Column("venue", sa.Text, nullable=False),
    sa.Column("venue_market_id", sa.Text, nullable=False),
    sa.Column("venue_series_id", sa.Text),
    sa.Column("market_type", sa.Text, nullable=False),
    sa.Column("group_role", sa.Text, nullable=False),
    sa.Column("status", sa.Text, nullable=False),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
    sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
    sa.PrimaryKeyConstraint("market_id", name="pk_market"),
    sa.UniqueConstraint("venue", "venue_market_id", name="uq_market_venue_venue_market_id"),
)
_add_enum_check(market, "group_role", tuple(member.value for member in GroupRole))
_add_enum_check(market, "status", tuple(member.value for member in MarketStatus))
sa.Index("ix_market_venue_status", market.c.venue, market.c.status)

market_version = sa.Table(
    "market_version",
    metadata,
    sa.Column("version_id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
    sa.Column("market_id", sa.Text, nullable=False),
    sa.Column("valid", TSTZRANGE, nullable=False),
    sa.Column("claim_hash", sa.Text, nullable=False),
    sa.Column("market_type", sa.Text, nullable=False),
    sa.Column("group_role", sa.Text, nullable=False),
    sa.Column("comparator", sa.Text, nullable=False),
    sa.Column("threshold_micros", sa.BigInteger),
    sa.Column("deadline_ms", sa.BigInteger),
    sa.Column("time_basis", sa.Text, nullable=False),
    sa.Column("tick_micros", sa.BigInteger, nullable=False),
    sa.Column("settlement_authority", sa.Text),
    sa.Column(
        "settlement_authority_proxied",
        sa.Boolean,
        nullable=False,
        server_default=sa.text("false"),
    ),
    sa.Column("rules_primary", sa.Text, nullable=False, server_default=sa.text("''")),
    sa.Column("rules_secondary", sa.Text),
    sa.PrimaryKeyConstraint("version_id", name="pk_market_version"),
    sa.ForeignKeyConstraint(
        ["market_id"],
        ["market.market_id"],
        name="fk_market_version_market_id_market",
        ondelete="RESTRICT",
    ),
)
_add_enum_check(market_version, "group_role", tuple(member.value for member in GroupRole))
_add_enum_check(market_version, "comparator", tuple(member.value for member in Comparator))
_add_enum_check(market_version, "time_basis", _TIME_BASES)
_add_check(
    market_version,
    "market_version_valid_half_open_check",
    "lower_inc(valid) AND NOT upper_inc(valid)",
)
_add_check(market_version, "market_version_tick_micros_check", "tick_micros > 0")
MARKET_VERSION_NO_OVERLAP: Final[sa.DDL] = sa.DDL(  # type: ignore[no-untyped-call]
    "ALTER TABLE market_version ADD CONSTRAINT market_version_no_overlap "
    "EXCLUDE USING gist (market_id WITH =, valid WITH &&)"
)
event.listen(market_version, "after_create", MARKET_VERSION_NO_OVERLAP)
sa.Index("ix_market_version_claim_hash", market_version.c.claim_hash)
sa.Index("ix_market_version_valid", market_version.c.valid, postgresql_using="gist")

outcome = sa.Table(
    "outcome",
    metadata,
    sa.Column("market_id", sa.Text, nullable=False),
    sa.Column("outcome_index", sa.Integer, nullable=False),
    sa.Column("label", sa.Text, nullable=False),
    sa.Column("token_id", sa.Text),
    sa.Column("condition_id", sa.Text),
    sa.PrimaryKeyConstraint("market_id", "outcome_index", name="pk_outcome"),
    sa.ForeignKeyConstraint(
        ["market_id"],
        ["market.market_id"],
        name="fk_outcome_market_id_market",
        ondelete="RESTRICT",
    ),
)
_add_non_negative_check(outcome, "outcome_index")
sa.Index(
    "uq_outcome_token_id",
    outcome.c.token_id,
    unique=True,
    postgresql_where=sa.text("token_id IS NOT NULL"),
)
sa.Index(
    "ix_outcome_condition_id",
    outcome.c.condition_id,
    postgresql_where=sa.text("condition_id IS NOT NULL"),
)


raw_segment = sa.Table(
    "raw_segment",
    metadata,
    sa.Column("dt", sa.Date, nullable=False),
    sa.Column("venue", sa.Text, nullable=False),
    sa.Column("channel", sa.Text, nullable=False),
    sa.Column("sha256", sa.Text, nullable=False),
    sa.Column("object_key", sa.Text, nullable=False),
    sa.Column("byte_size", sa.BigInteger, nullable=False),
    sa.Column("row_count", sa.BigInteger, nullable=False),
    sa.Column("first_ts_ms", sa.BigInteger),
    sa.Column("last_ts_ms", sa.BigInteger),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
    sa.UniqueConstraint(
        "venue", "channel", "sha256", "dt", name="uq_raw_segment_venue_channel_sha256_dt"
    ),
    postgresql_partition_by="RANGE (dt)",
)
_add_check(raw_segment, "raw_segment_sha256_check", f"sha256 ~ {_literal(_SHA256_HEX)}")
_add_non_negative_check(raw_segment, "byte_size")
_add_non_negative_check(raw_segment, "row_count")

book_head = sa.Table(
    "book_head",
    metadata,
    sa.Column("venue", sa.Text, nullable=False),
    sa.Column("market_id", sa.Text, nullable=False),
    sa.Column("status", sa.Text, nullable=False),
    sa.Column("best_bid_micros", sa.BigInteger),
    sa.Column("best_ask_micros", sa.BigInteger),
    sa.Column("seq_or_hash", sa.Text),
    sa.Column("ts_exchange_ms", sa.BigInteger),
    sa.Column("ts_recv_ms", sa.BigInteger, nullable=False),
    sa.Column("age_ms", sa.BigInteger),
    sa.Column("age_basis", sa.Text, nullable=False, server_default=sa.text("'VENUE'")),
    sa.Column("crossed", sa.Boolean, nullable=False, server_default=sa.text("false")),
    sa.Column("source", sa.Text, nullable=False),
    sa.Column("reason", sa.Text),
    sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
    sa.PrimaryKeyConstraint("venue", "market_id", name="pk_book_head"),
)
_add_enum_check(book_head, "status", tuple(member.value for member in BookStatus))
_add_enum_check(book_head, "source", tuple(member.value for member in BookSource))
_add_enum_check(book_head, "reason", tuple(member.value for member in ReasonCode))
_add_enum_check(book_head, "age_basis", _AGE_BASES)
_add_range_check(book_head, "best_bid_micros", 0, _MICROS_PER_SHARE)
_add_range_check(book_head, "best_ask_micros", 0, _MICROS_PER_SHARE)
_add_non_negative_check(book_head, "ts_recv_ms")
_add_non_negative_check(book_head, "age_ms")
sa.Index(
    "ix_book_head_not_live",
    book_head.c.status,
    postgresql_where=sa.text("status <> 'LIVE'"),
)

book_snapshot_index = sa.Table(
    "book_snapshot_index",
    metadata,
    sa.Column("dt", sa.Date, nullable=False),
    sa.Column("venue", sa.Text, nullable=False),
    sa.Column("market_id", sa.Text, nullable=False),
    sa.Column("conn_epoch", sa.BigInteger, nullable=False, server_default=sa.text("0")),
    sa.Column("seq_or_hash", sa.Text, nullable=False),
    sa.Column("ts_recv_ms", sa.BigInteger, nullable=False),
    sa.Column("ts_exchange_ms", sa.BigInteger),
    sa.Column("best_bid_micros", sa.BigInteger),
    sa.Column("best_ask_micros", sa.BigInteger),
    sa.Column("crossed", sa.Boolean, nullable=False, server_default=sa.text("false")),
    sa.Column("status", sa.Text, nullable=False),
    sa.Column("source", sa.Text, nullable=False),
    sa.Column("object_key", sa.Text, nullable=False),
    sa.Column("sha256", sa.Text),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
    sa.UniqueConstraint(
        "venue",
        "market_id",
        "conn_epoch",
        "seq_or_hash",
        "dt",
        name="uq_book_snapshot_index_book_key",
    ),
    postgresql_partition_by="RANGE (dt)",
)
_add_enum_check(book_snapshot_index, "status", tuple(member.value for member in BookStatus))
_add_enum_check(book_snapshot_index, "source", tuple(member.value for member in BookSource))
_add_range_check(book_snapshot_index, "best_bid_micros", 0, _MICROS_PER_SHARE)
_add_range_check(book_snapshot_index, "best_ask_micros", 0, _MICROS_PER_SHARE)
_add_non_negative_check(book_snapshot_index, "ts_recv_ms")
_add_check(
    book_snapshot_index, "book_snapshot_index_sha256_check", f"sha256 ~ {_literal(_SHA256_HEX)}"
)
sa.Index(
    "ix_book_snapshot_index_venue_market_id_ts_recv_ms",
    book_snapshot_index.c.venue,
    book_snapshot_index.c.market_id,
    sa.desc(book_snapshot_index.c.ts_recv_ms),
)

trade = sa.Table(
    "trade",
    metadata,
    sa.Column("dt", sa.Date, nullable=False),
    sa.Column("venue", sa.Text, nullable=False),
    sa.Column("market_id", sa.Text, nullable=False),
    sa.Column("outcome_index", sa.Integer, nullable=False),
    sa.Column("price_micros", sa.BigInteger, nullable=False),
    sa.Column("qty_micros", sa.BigInteger, nullable=False),
    sa.Column("qty_basis", sa.Text, nullable=False),
    sa.Column("taker_side", sa.Text, nullable=False),
    sa.Column("ts_exchange_ms", sa.BigInteger),
    sa.Column("ts_recv_ms", sa.BigInteger, nullable=False),
    sa.Column("venue_trade_id", sa.Text, nullable=False),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
    sa.UniqueConstraint("venue", "venue_trade_id", "dt", name="uq_trade_venue_venue_trade_id_dt"),
    postgresql_partition_by="RANGE (dt)",
)
_add_non_negative_check(trade, "outcome_index")
_add_range_check(trade, "price_micros", 0, _MICROS_PER_SHARE)
_add_non_negative_check(trade, "qty_micros")
_add_enum_check(trade, "qty_basis", tuple(member.value for member in QtyBasis))
_add_enum_check(trade, "taker_side", _TAKER_SIDES)
_add_non_negative_check(trade, "ts_recv_ms")
sa.Index(
    "ix_trade_venue_market_id_ts_recv_ms",
    trade.c.venue,
    trade.c.market_id,
    sa.desc(trade.c.ts_recv_ms),
)
sa.Index("ix_trade_ts_recv_ms_brin", trade.c.ts_recv_ms, postgresql_using="brin")

resolution = sa.Table(
    "resolution",
    metadata,
    sa.Column("dt", sa.Date, nullable=False),
    sa.Column("venue", sa.Text, nullable=False),
    sa.Column("market_id", sa.Text, nullable=False),
    sa.Column("observed_at_ms", sa.BigInteger, nullable=False),
    sa.Column("status", sa.Text, nullable=False),
    sa.Column("payouts_micro_usdc", sa.ARRAY(sa.BigInteger), nullable=False),
    sa.Column("settlement_value_micros", sa.BigInteger),
    sa.Column("settlement_ts_ms", sa.BigInteger),
    sa.Column("symmetric_payout", sa.Boolean),
    sa.Column("resolution_source", sa.Text),
    sa.Column("proposed_price", sa.BigInteger),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
    sa.UniqueConstraint(
        "venue",
        "market_id",
        "observed_at_ms",
        "status",
        "dt",
        name="uq_resolution_venue_market_id_observed_at_ms_status_dt",
    ),
    postgresql_partition_by="RANGE (dt)",
)
_add_non_negative_check(resolution, "observed_at_ms")
_add_check(
    resolution,
    "resolution_payouts_micro_usdc_check",
    f"coalesce(array_length(payouts_micro_usdc, 1), 0) = {_BINARY_PAYOUTS}",
)
_add_range_check(resolution, "proposed_price", 0, _MICROS_PER_SHARE)


sa.Table(
    "idempotency_key",
    metadata,
    sa.Column("scope", sa.Text, nullable=False),
    sa.Column("key", sa.Text, nullable=False),
    sa.Column("request_hash", sa.Text, nullable=False),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
    sa.PrimaryKeyConstraint("scope", "key", name="pk_idempotency_key"),
)

pipeline_check = sa.Table(
    "pipeline_check",
    metadata,
    sa.Column("check_name", sa.Text, nullable=False),
    sa.Column("partition_key", sa.Text, nullable=False),
    sa.Column("status", sa.Text, nullable=False),
    sa.Column("last_success_ms", sa.BigInteger),
    sa.Column("lag_ms", sa.BigInteger),
    sa.Column("items_seen", sa.BigInteger),
    sa.Column("items_expected", sa.BigInteger),
    sa.Column("completeness_micros", sa.BigInteger),
    sa.Column("degraded_reason", sa.Text),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
    sa.UniqueConstraint(
        "check_name", "partition_key", name="uq_pipeline_check_check_name_partition_key"
    ),
)
_add_non_negative_check(pipeline_check, "lag_ms")
_add_range_check(pipeline_check, "completeness_micros", 0, _MICROS_PER_SHARE)
