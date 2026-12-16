from collections.abc import Sequence
from typing import Any, Final

import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.dialects.postgresql import TSTZRANGE

from pme.contracts import enums
from pme.contracts.normalize import DeadLetterReason
from pme.store.partitions import is_partition_child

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
_CLAUSE_HASH = "^v[0-9]+:[0-9a-f]{64}$"


def literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def add_check(table: sa.Table, suffix: str, condition: str) -> None:
    name = f"{table.name}_{suffix}_check"
    table.append_constraint(sa.CheckConstraint(condition, name=name))


def add_enum_check(table: sa.Table, column: str, values: Sequence[str]) -> None:
    add_check(table, column, f"{column} IN ({', '.join(literal(value) for value in values)})")


def add_range_check(table: sa.Table, column: str, low: int, high: int) -> None:
    add_check(table, column, f"{column} BETWEEN {low} AND {high}")


def add_non_negative_check(table: sa.Table, *columns: str) -> None:
    for column in columns:
        add_check(table, column, f"{column} >= 0")


def columns(
    kind: type[sa.types.TypeEngine[Any]] | sa.types.TypeEngine[Any],
    *names: str,
    nullable: bool = False,
    default: str | None = None,
) -> tuple[sa.Column[Any], ...]:
    server_default = None if default is None else sa.text(default)
    return tuple(
        sa.Column(name, kind, nullable=nullable, server_default=server_default) for name in names
    )


def declare(
    name: str, *items: sa.Column[Any] | sa.Constraint | sa.Index, partition_by: str | None = None
) -> sa.Table:
    if partition_by is None:
        return sa.Table(name, metadata, *items)
    return sa.Table(name, metadata, *items, postgresql_partition_by=partition_by)


def unique(name: str, fields: str) -> sa.UniqueConstraint:
    # Space-separated column names keep each constraint declaration on one line.
    return sa.UniqueConstraint(*fields.split(), name=name)


def foreign_key(column: str, target: str, *, name: str) -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint([column], [target], name=name, ondelete="RESTRICT")


def present(column: str) -> sa.TextClause:
    return sa.text(f"{column} IS NOT NULL")


venue_series = declare(
    "venue_series",
    *columns(sa.Text, "venue", "venue_id"),
    *columns(sa.Text, "title", default="''"),
    *columns(sa.Text, "category", "frequency", "market_type", nullable=True),
    *columns(sa.DateTime(timezone=True), "created_at", default="now()"),
    sa.PrimaryKeyConstraint("venue", "venue_id", name="pk_venue_series"),
)
venue_event = declare(
    "venue_event",
    *columns(sa.Text, "venue", "venue_id"),
    *columns(sa.Text, "series_id", nullable=True),
    *columns(sa.Text, "title", default="''"),
    *columns(sa.Text, "category", nullable=True),
    *columns(sa.BigInteger, "open_ts_ms", "close_ts_ms", nullable=True),
    *columns(sa.Text, "status", nullable=True),
    *columns(
        sa.Boolean,
        "enable_neg_risk",
        "neg_risk_augmented",
        "mutually_exclusive",
        nullable=True,
    ),
    *columns(sa.Text, "collateral_return_type", nullable=True),
    *columns(sa.DateTime(timezone=True), "created_at", default="now()"),
    sa.PrimaryKeyConstraint("venue", "venue_id", name="pk_venue_event"),
)
market = declare(
    "market",
    sa.Column("market_id", sa.Text, primary_key=True),
    *columns(sa.Text, "venue", "venue_market_id"),
    *columns(sa.Text, "venue_series_id", nullable=True),
    *columns(
        sa.Text,
        "venue_event_id",
        "question_id",
        "neg_risk_market_id",
        "neg_risk_request_id",
        nullable=True,
    ),
    *columns(sa.Text, "market_type", "group_role", "status"),
    *columns(sa.Integer, "group_cardinality", default="1"),
    *columns(sa.Text, "group_semantics", default="'independent'"),
    *columns(sa.DateTime(timezone=True), "created_at", default="now()"),
    *columns(sa.DateTime(timezone=True), "updated_at", default="now()"),
    sa.PrimaryKeyConstraint("market_id", name="pk_market"),
    unique("uq_market_venue_venue_market_id", "venue venue_market_id"),
    sa.Index("ix_market_venue_status", "venue", "status"),
)
add_enum_check(market, "group_role", tuple(member.value for member in enums.GroupRole))
add_enum_check(market, "status", tuple(member.value for member in enums.MarketStatus))
add_enum_check(market, "group_semantics", tuple(member.value for member in enums.GroupSemantics))
add_check(
    market,
    "group_role_cardinality",
    "(group_role = 'WHOLE' AND group_cardinality = 1) "
    "OR (group_role = 'MEMBER' AND group_cardinality >= 2)",
)
market_version = declare(
    "market_version",
    sa.Column("version_id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
    *columns(sa.Text, "market_id"),
    sa.Column("valid", TSTZRANGE, nullable=False),
    *columns(sa.Text, "claim_hash", "clause_hash", "market_type", "group_role", "comparator"),
    *columns(
        sa.BigInteger, "threshold_micros", "cap_threshold_micros", "deadline_ms", nullable=True
    ),
    *columns(sa.Text, "time_basis"),
    *columns(sa.BigInteger, "tick_micros"),
    *columns(sa.Text, "settlement_authority", nullable=True),
    *columns(sa.Boolean, "settlement_authority_proxied", default="false"),
    *columns(sa.Text, "rules_primary", default="''"),
    *columns(sa.Text, "rules_secondary", nullable=True),
    sa.PrimaryKeyConstraint("version_id", name="pk_market_version"),
    foreign_key("market_id", "market.market_id", name="fk_market_version_market_id_market"),
    sa.Index("ix_market_version_claim_hash", "claim_hash"),
    sa.Index("ix_market_version_valid", "valid", postgresql_using="gist"),
)
add_enum_check(market_version, "group_role", tuple(member.value for member in enums.GroupRole))
add_enum_check(market_version, "comparator", tuple(member.value for member in enums.Comparator))
add_enum_check(market_version, "time_basis", _TIME_BASES)
add_check(market_version, "valid_half_open", "lower_inc(valid) AND NOT upper_inc(valid)")
add_check(market_version, "tick_micros", "tick_micros > 0")
add_check(market_version, "clause_hash", f"clause_hash ~ {literal(_CLAUSE_HASH)}")
add_check(
    market_version,
    "cap_threshold_micros",
    f"(comparator = {literal('BETWEEN')} AND threshold_micros IS NOT NULL "
    "AND cap_threshold_micros IS NOT NULL AND threshold_micros < cap_threshold_micros) "
    f"OR (comparator <> {literal('BETWEEN')} AND cap_threshold_micros IS NULL)",
)
MARKET_VERSION_NO_OVERLAP: Final[sa.DDL] = sa.DDL(  # type: ignore[no-untyped-call]
    "ALTER TABLE market_version ADD CONSTRAINT market_version_no_overlap "
    "EXCLUDE USING gist (market_id WITH =, valid WITH &&)"
)
event.listen(market_version, "after_create", MARKET_VERSION_NO_OVERLAP)
outcome = declare(
    "outcome",
    *columns(sa.Text, "market_id"),
    sa.Column("outcome_index", sa.Integer, nullable=False),
    *columns(sa.Text, "label"),
    *columns(sa.Text, "token_id", "condition_id", nullable=True),
    sa.PrimaryKeyConstraint("market_id", "outcome_index", name="pk_outcome"),
    foreign_key("market_id", "market.market_id", name="fk_outcome_market_id_market"),
    sa.Index("uq_outcome_token_id", "token_id", unique=True, postgresql_where=present("token_id")),
    sa.Index("ix_outcome_condition_id", "condition_id", postgresql_where=present("condition_id")),
)
add_non_negative_check(outcome, "outcome_index")
raw_segment = declare(
    "raw_segment",
    sa.Column("dt", sa.Date, nullable=False),
    *columns(sa.Text, "venue", "channel", "sha256", "object_key"),
    *columns(sa.BigInteger, "byte_size", "row_count"),
    *columns(sa.BigInteger, "first_ts_ms", "last_ts_ms", nullable=True),
    *columns(sa.DateTime(timezone=True), "created_at", default="now()"),
    unique("uq_raw_segment_venue_channel_sha256_dt", "venue channel sha256 dt"),
    partition_by="RANGE (dt)",
)
add_check(raw_segment, "sha256", f"sha256 ~ {literal(_SHA256_HEX)}")
add_non_negative_check(raw_segment, "byte_size", "row_count")
book_head = declare(
    "book_head",
    *columns(sa.Text, "venue", "market_id", "status"),
    *columns(sa.BigInteger, "best_bid_micros", "best_ask_micros", nullable=True),
    *columns(sa.Text, "seq_or_hash", nullable=True),
    *columns(sa.BigInteger, "ts_exchange_ms", nullable=True),
    *columns(sa.BigInteger, "ts_recv_ms"),
    *columns(sa.BigInteger, "age_ms", nullable=True),
    *columns(sa.Text, "age_basis", default="'VENUE'"),
    *columns(sa.Boolean, "crossed", default="false"),
    *columns(sa.Text, "source"),
    *columns(sa.Text, "reason", nullable=True),
    *columns(sa.DateTime(timezone=True), "updated_at", default="now()"),
    sa.PrimaryKeyConstraint("venue", "market_id", name="pk_book_head"),
    sa.Index("ix_book_head_not_live", "status", postgresql_where=sa.text("status <> 'LIVE'")),
)
add_enum_check(book_head, "status", tuple(member.value for member in enums.BookStatus))
add_enum_check(book_head, "source", tuple(member.value for member in enums.BookSource))
add_enum_check(book_head, "reason", tuple(member.value for member in enums.ReasonCode))
add_enum_check(book_head, "age_basis", _AGE_BASES)
add_range_check(book_head, "best_bid_micros", 0, _MICROS_PER_SHARE)
add_range_check(book_head, "best_ask_micros", 0, _MICROS_PER_SHARE)
add_non_negative_check(book_head, "ts_recv_ms", "age_ms")
book_snapshot_index = declare(
    "book_snapshot_index",
    sa.Column("dt", sa.Date, nullable=False),
    *columns(sa.Text, "venue", "market_id"),
    *columns(sa.BigInteger, "conn_epoch", default="0"),
    *columns(sa.Text, "seq_or_hash"),
    *columns(sa.BigInteger, "ts_recv_ms"),
    *columns(sa.BigInteger, "ts_exchange_ms", nullable=True),
    *columns(sa.BigInteger, "best_bid_micros", "best_ask_micros", nullable=True),
    *columns(sa.Boolean, "crossed", default="false"),
    *columns(sa.Text, "status", "source", "object_key"),
    *columns(sa.Text, "sha256", nullable=True),
    *columns(sa.DateTime(timezone=True), "created_at", default="now()"),
    unique("uq_book_snapshot_index_book_key", "venue market_id conn_epoch seq_or_hash dt"),
    partition_by="RANGE (dt)",
)
add_enum_check(book_snapshot_index, "status", tuple(member.value for member in enums.BookStatus))
add_enum_check(book_snapshot_index, "source", tuple(member.value for member in enums.BookSource))
add_range_check(book_snapshot_index, "best_bid_micros", 0, _MICROS_PER_SHARE)
add_range_check(book_snapshot_index, "best_ask_micros", 0, _MICROS_PER_SHARE)
add_non_negative_check(book_snapshot_index, "ts_recv_ms")
add_check(book_snapshot_index, "sha256", f"sha256 ~ {literal(_SHA256_HEX)}")
sa.Index(
    "ix_book_snapshot_index_venue_market_id_ts_recv_ms",
    book_snapshot_index.c.venue,
    book_snapshot_index.c.market_id,
    sa.desc(book_snapshot_index.c.ts_recv_ms),
)
trade = declare(
    "trade",
    sa.Column("dt", sa.Date, nullable=False),
    *columns(sa.Text, "venue", "market_id"),
    sa.Column("outcome_index", sa.Integer, nullable=False),
    *columns(sa.BigInteger, "price_micros", "qty_micros"),
    *columns(sa.Text, "qty_basis", "taker_side"),
    *columns(sa.BigInteger, "ts_exchange_ms", nullable=True),
    *columns(sa.BigInteger, "ts_recv_ms"),
    *columns(sa.Text, "venue_trade_id"),
    *columns(sa.DateTime(timezone=True), "created_at", default="now()"),
    unique("uq_trade_venue_venue_trade_id_dt", "venue venue_trade_id dt"),
    sa.Index("ix_trade_ts_recv_ms_brin", "ts_recv_ms", postgresql_using="brin"),
    partition_by="RANGE (dt)",
)
add_non_negative_check(trade, "outcome_index", "qty_micros", "ts_recv_ms")
add_range_check(trade, "price_micros", 0, _MICROS_PER_SHARE)
add_enum_check(trade, "qty_basis", tuple(member.value for member in enums.QtyBasis))
add_enum_check(trade, "taker_side", _TAKER_SIDES)
sa.Index(
    "ix_trade_venue_market_id_ts_recv_ms",
    trade.c.venue,
    trade.c.market_id,
    sa.desc(trade.c.ts_recv_ms),
)
resolution = declare(
    "resolution",
    sa.Column("dt", sa.Date, nullable=False),
    *columns(sa.Text, "venue", "market_id"),
    *columns(sa.BigInteger, "observed_at_ms"),
    *columns(sa.Text, "status"),
    sa.Column("payouts_micro_usdc", sa.ARRAY(sa.BigInteger), nullable=False),
    *columns(sa.BigInteger, "settlement_value_micros", "settlement_ts_ms", nullable=True),
    *columns(sa.Boolean, "symmetric_payout", nullable=True),
    *columns(sa.Text, "resolution_source", nullable=True),
    *columns(sa.BigInteger, "proposed_price", nullable=True),
    *columns(sa.DateTime(timezone=True), "created_at", default="now()"),
    unique(
        "uq_resolution_venue_market_id_observed_at_ms_status_dt",
        "venue market_id observed_at_ms status dt",
    ),
    partition_by="RANGE (dt)",
)
add_non_negative_check(resolution, "observed_at_ms")
add_check(
    resolution,
    "payouts_micro_usdc",
    f"coalesce(array_length(payouts_micro_usdc, 1), 0) = {_BINARY_PAYOUTS}",
)
add_range_check(resolution, "proposed_price", 0, _MICROS_PER_SHARE)
idempotency_key = declare(
    "idempotency_key",
    *columns(sa.Text, "scope", "key", "request_hash"),
    *columns(sa.DateTime(timezone=True), "created_at", default="now()"),
    sa.PrimaryKeyConstraint("scope", "key", name="pk_idempotency_key"),
)
pipeline_check = declare(
    "pipeline_check",
    *columns(sa.Text, "check_name", "partition_key", "status"),
    *columns(sa.Text, "mode", default="'LIVE'"),
    *columns(sa.BigInteger, "last_success_ms", "lag_ms", "items_seen", nullable=True),
    *columns(sa.BigInteger, "items_expected", "completeness_micros", nullable=True),
    *columns(sa.Text, "degraded_reason", nullable=True),
    *columns(sa.DateTime(timezone=True), "created_at", default="now()"),
    *columns(sa.BigInteger, "observed_at_ms"),
    unique(
        "uq_pipeline_check_check_name_partition_key_observed_at_ms",
        "check_name partition_key observed_at_ms",
    ),
)
add_non_negative_check(pipeline_check, "lag_ms")
add_range_check(pipeline_check, "completeness_micros", 0, _MICROS_PER_SHARE)
add_enum_check(pipeline_check, "mode", tuple(member.value for member in enums.PipelineMode))
sa.Index(
    "ix_pipeline_check_check_name_observed_at_ms",
    pipeline_check.c.check_name,
    sa.desc(pipeline_check.c.observed_at_ms),
)
ingest_checkpoint = declare(
    "ingest_checkpoint",
    *columns(sa.Text, "venue", "endpoint", "canonical_query"),
    *columns(sa.Text, "cursor", "last_fingerprint", nullable=True),
    *columns(sa.BigInteger, "pages", default="0"),
    *columns(sa.BigInteger, "updated_at_ms"),
    *columns(sa.BigInteger, "completed_at_ms", nullable=True),
    sa.PrimaryKeyConstraint("venue", "endpoint", "canonical_query", name="pk_ingest_checkpoint"),
)
add_non_negative_check(ingest_checkpoint, "pages", "updated_at_ms", "completed_at_ms")
dead_letter = declare(
    "dead_letter",
    *columns(sa.Text, "venue", "payload_sha256", "reason", "detail", "object_key"),
    *columns(sa.Text, "venue_market_id", "bronze_object_key", nullable=True),
    *columns(sa.BigInteger, "ts_recv_ms"),
    sa.Column("replayed_at", sa.DateTime(timezone=True), nullable=True),
    *columns(sa.DateTime(timezone=True), "created_at", "updated_at", default="now()"),
    sa.PrimaryKeyConstraint("venue", "payload_sha256", name="pk_dead_letter"),
)
add_check(dead_letter, "payload_sha256", f"payload_sha256 ~ {literal(_SHA256_HEX)}")
add_enum_check(dead_letter, "reason", tuple(member.value for member in DeadLetterReason))
add_non_negative_check(dead_letter, "ts_recv_ms")
