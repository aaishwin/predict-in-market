"""The twelve Phase 4 tables, as SQLAlchemy metadata (anchor `### Data model`, lines 206-268).

`metadata` is the single definition of the persistence model. `alembic/env.py` uses it for
`target_metadata` (`from pme.store.schema import metadata`); revisions 0001 and 0002 carry
hand-written DDL whose names are copied from here, which is why every constraint in this
module has an explicit name.

Four deviations from a textbook schema, named rather than silent:

1. **No `JSONB` (or `JSON`) payload column anywhere** (D-03). Raw frames live in the object
   store; a JSONB copy in Postgres buys TOAST bloat and loses type, `CHECK` and statistics.
   Depth never becomes a row (D-03), so `book_snapshot_index` holds a pointer
   (`object_key`, `sha256`), not the book.
2. **`book_snapshot_index.conn_epoch` is `NOT NULL DEFAULT 0`.** Polymarket publishes no
   connection epoch, so a nullable column would make `UNIQUE (venue, market_id, conn_epoch,
   seq_or_hash, dt)` inert for every Polymarket row: PostgreSQL treats each `NULL` as
   distinct, and duplicate ids would pass. `0` is a value, so the key binds.
3. **`pipeline_check` uses `partition_key`, not `partition`**, to keep a reserved word out
   of the DDL and out of every query that has to quote it.
4. **`idempotency_key` carries `request_hash` and no response body.** A retry compares the
   hash of the request it replayed; storing the response would make the table a cache with
   an expiry policy nobody agreed to.

Two more facts this module states because they are not derivable from the DDL:

* **The four bulk tables (`raw_segment`, `book_snapshot_index`, `trade`, `resolution`) have
  no foreign key to `market`.** They are the high-write path, and a per-insert reference
  check on a partitioned table is a cross-check the ingest order cannot guarantee (bronze
  frames arrive before the market row is upserted). `outcome` and `market_version` do carry
  `REFERENCES market(market_id) ON DELETE RESTRICT`, because those rows are written by the
  identity path that has the market in hand.
* **Enum columns are `TEXT` plus a named `CHECK` whose literal list is derived here from
  `pme.contracts.enums`** (D-P4-08). Deriving means a new enum member shows up as a
  metadata change instead of being silently absent from a fresh database. Revisions must
  **freeze** their literal list instead: a revision that computes DDL at run time makes a
  database built today differ from one built last month while `alembic check` still reports
  empty. `schema.py` is the drift detector; the revisions are the record.

Enum checks are also written for the three `Literal`-typed columns (`time_basis`,
`taker_side`, `age_basis`), whose value sets are literals in the contracts rather than
`StrEnum`s, so they are spelled out below and pinned to `typing.get_args` by the metadata
tests.

`btree_gist` is required by `market_version`'s exclusion constraint and is created by
migration 0001, not here: `metadata.create_all` on a database without the extension fails
on that one statement, by design.
"""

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

# No template below uses `%(constraint_name)s`: an explicitly named constraint keeps that
# name verbatim, so the name a revision writes by hand and the name this metadata builds
# agree. A constraint that forgets its name still gets a deterministic one.
NAMING_CONVENTION: Final[dict[str, str]] = {
    "ix": "ix_%(table_name)s_%(column_0_N_name)s",
    "uq": "uq_%(table_name)s_%(column_0_N_name)s",
    "ck": "ck_%(table_name)s_%(column_0_N_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}

metadata: Final[sa.MetaData] = sa.MetaData(naming_convention=NAMING_CONVENTION)

# The three `Literal` column vocabularies (see the module docstring). Spelled out, then
# pinned to the contracts by `tests/store/test_schema.py`.
_TIME_BASES: Final[tuple[str, ...]] = ("instant", "close_of_period")
_TAKER_SIDES: Final[tuple[str, ...]] = ("buy", "sell")
_AGE_BASES: Final[tuple[str, ...]] = ("VENUE", "RECEIVE")

# A settled binary market pays two sides. The array length rule is a `CHECK` so a combo
# cannot be stored as if it were binary (records.py BINARY_PAYOUT_COUNT).
_BINARY_PAYOUTS = 2
_MICROS_PER_SHARE = 1_000_000
_SHA256_HEX = "^[0-9a-f]{64}$"


def _literal(value: str) -> str:
    """A SQL string literal. The inputs are code constants, and quoting stays honest."""
    return "'" + value.replace("'", "''") + "'"


def _in_list(values: Sequence[str]) -> str:
    return ", ".join(_literal(value) for value in values)


def _add_check(table: sa.Table, name: str, condition: str) -> None:
    table.append_constraint(sa.CheckConstraint(condition, name=name))


def _add_enum_check(table: sa.Table, column: str, values: Sequence[str]) -> None:
    """`<table>_<column>_check`, literals in enum declaration order (D-P4-08).

    A NULL passes: `NULL IN (...)` is unknown, not false, so the nullable
    `book_head.reason` needs no `IS NULL OR` branch.
    """
    _add_check(table, f"{table.name}_{column}_check", f"{column} IN ({_in_list(values)})")


def _add_range_check(table: sa.Table, column: str, low: int, high: int) -> None:
    _add_check(table, f"{table.name}_{column}_check", f"{column} BETWEEN {low} AND {high}")


def _add_non_negative_check(table: sa.Table, column: str) -> None:
    _add_check(table, f"{table.name}_{column}_check", f"{column} >= 0")


def _now() -> sa.TextClause:
    return sa.text("now()")


# --- identity: venue → market → version → outcome --------------------------------------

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

# `series_id` is a soft reference, not a foreign key: events and series arrive on separate
# polls, so an FK would let ingest order reject a legal payload.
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

# SCD2: the current version has `upper(valid) = 'infinity'`, and a new claim closes the old
# row in the same transaction. Unpartitioned on purpose (plan remaining item 5): PostgreSQL
# allows an exclusion constraint on a partitioned table only when every partition-key column
# is compared for equality, which would weaken this to "no overlap per partition".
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
    # D-P4-06: an addressable identity. `claim_hash` cannot be one, because a claim can
    # revert (v1 → v2 → v1) and leave two rows with one hash.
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
# `&&` assumes `[)`: an inclusive upper bound would make two touching versions overlap, so
# the range's inclusivity is enforced above rather than assumed here.
# SQLAlchemy ships `DDL.__init__` untyped, and `strict` refuses an untyped call; the
# ignore is one expression wide because there is exactly one raw-DDL statement here.
MARKET_VERSION_NO_OVERLAP: Final[sa.DDL] = sa.DDL(  # type: ignore[no-untyped-call]
    "ALTER TABLE market_version ADD CONSTRAINT market_version_no_overlap "
    "EXCLUDE USING gist (market_id WITH =, valid WITH &&)"
)
event.listen(market_version, "after_create", MARKET_VERSION_NO_OVERLAP)
# `claim_hash` is what Phase 17 compares; `valid` serves the "version live at T" range query.
sa.Index("ix_market_version_claim_hash", market_version.c.claim_hash)
sa.Index("ix_market_version_valid", market_version.c.valid, postgresql_using="gist")

outcome = sa.Table(
    "outcome",
    metadata,
    sa.Column("market_id", sa.Text, nullable=False),
    # INTEGER: an outcome count per market is small, unlike the ids and micros elsewhere.
    sa.Column("outcome_index", sa.Integer, nullable=False),
    sa.Column("label", sa.Text, nullable=False),
    sa.Column("token_id", sa.Text),
    sa.Column("condition_id", sa.Text),
    # Leftmost key column is `market_id`, so it also serves the foreign key check.
    sa.PrimaryKeyConstraint("market_id", "outcome_index", name="pk_outcome"),
    sa.ForeignKeyConstraint(
        ["market_id"],
        ["market.market_id"],
        name="fk_outcome_market_id_market",
        ondelete="RESTRICT",
    ),
)
_add_non_negative_check(outcome, "outcome_index")
# Partial rather than plain UNIQUE: most Polymarket rows carry no `token_id`, and a plain
# UNIQUE would be inert for them while still allowing duplicate ids to be inserted.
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

# --- bulk: partitioned by `dt`, no FK to `market` ---------------------------------------

# No primary key: on a partitioned table it would have to include `dt`, and the idempotency
# key below already does the identifying. `UNIQUE` on a partitioned parent must include the
# partition key, so idempotency is per day — which is what the partition means (D-P4-05).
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

# One row per market: the upsert key is the primary key, which is also the natural key.
book_head = sa.Table(
    "book_head",
    metadata,
    sa.Column("venue", sa.Text, nullable=False),
    sa.Column("market_id", sa.Text, nullable=False),
    sa.Column("status", sa.Text, nullable=False),
    # 0 and 1_000_000 are real prices; NULL is an absent side and never a zero (anchor 565).
    sa.Column("best_bid_micros", sa.BigInteger),
    sa.Column("best_ask_micros", sa.BigInteger),
    sa.Column("seq_or_hash", sa.Text),
    sa.Column("ts_exchange_ms", sa.BigInteger),
    sa.Column("ts_recv_ms", sa.BigInteger, nullable=False),
    sa.Column("age_ms", sa.BigInteger),
    # `VENUE`, not `RECEIVE`: D-07 says receive time is not an age, so a writer that
    # omits the basis must not silently store a transport age (revision 0003).
    sa.Column("age_basis", sa.Text, nullable=False, server_default=sa.text("'VENUE'")),
    sa.Column("crossed", sa.Boolean, nullable=False, server_default=sa.text("false")),
    sa.Column("source", sa.Text, nullable=False),
    sa.Column("reason", sa.Text),
    sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
    sa.PrimaryKeyConstraint("venue", "market_id", name="pk_book_head"),
)
_add_enum_check(book_head, "status", tuple(member.value for member in BookStatus))
_add_enum_check(book_head, "source", tuple(member.value for member in BookSource))
# Nullable, and `NULL IN (...)` is unknown rather than false, so an absent reason passes.
_add_enum_check(book_head, "reason", tuple(member.value for member in ReasonCode))
_add_enum_check(book_head, "age_basis", _AGE_BASES)
_add_range_check(book_head, "best_bid_micros", 0, _MICROS_PER_SHARE)
_add_range_check(book_head, "best_ask_micros", 0, _MICROS_PER_SHARE)
_add_non_negative_check(book_head, "ts_recv_ms")
_add_non_negative_check(book_head, "age_ms")
# Anchor line 256. Delivery reads the unhealthy heads, which are the minority, so the index
# is a fraction of the table instead of the table.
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
    # Named short rather than after all five columns: the five-column name is 64 bytes and
    # PostgreSQL truncates identifiers at 63, silently producing a name nothing can predict.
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
# The digest is what proves the object at `object_key` is the book this row describes, so a
# malformed one is refused the same way `raw_segment.sha256` refuses it. NULL still passes:
# a delta row may carry no object of its own.
_add_check(
    book_snapshot_index, "book_snapshot_index_sha256_check", f"sha256 ~ {_literal(_SHA256_HEX)}"
)
# Anchor line 252: the window scan is per market, newest first.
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
# Anchor line 253: a market's recent prints, plus a BRIN for "this time window" scans. BRIN
# is chosen because `ts_recv_ms` is append-monotonic, so its block summaries are narrow.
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
    # Micro-USDC per share, two payouts: 0, 500_000 or 1_000_000 for a binary market.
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
# `coalesce` closes the one hole `array_length` leaves: for an empty array it returns NULL,
# which passes a CHECK, so `'{}'` would be stored as a two-payout resolution.
_add_check(
    resolution,
    "resolution_payouts_micro_usdc_check",
    f"coalesce(array_length(payouts_micro_usdc, 1), 0) = {_BINARY_PAYOUTS}",
)
_add_range_check(resolution, "proposed_price", 0, _MICROS_PER_SHARE)

# --- operations ------------------------------------------------------------------------

# `request_hash` and no response body: a retry is checked for "same request", and the answer
# is recomputed rather than replayed from a table with no expiry discipline.
sa.Table(
    "idempotency_key",
    metadata,
    sa.Column("scope", sa.Text, nullable=False),
    sa.Column("key", sa.Text, nullable=False),
    sa.Column("request_hash", sa.Text, nullable=False),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
    sa.PrimaryKeyConstraint("scope", "key", name="pk_idempotency_key"),
)

# `partition_key`, not `partition`: the latter is a reserved word (see the module docstring).
# `completeness_micros` is a ratio as integer micros, because a float is banned in this file.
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
