"""Phase 4 schema v1: the eight plain tables, their constraints and their indexes.

This revision is a record, not a computation (D-P4-08). Every enum-backed `CHECK` below
carries its value list written out as a literal, copied from `pme.store.schema` at the time
this revision was written. Nothing here imports `pme.contracts.enums` or builds a list at
run time: a revision that computes its DDL makes a database built today differ from one
built last month while `alembic check` still reports empty. `schema.py` derives its lists so
drift is visible; this file freezes them so the built shape never moves.

Two things a reader will otherwise question:

* `market_version` carries no `venue`, `venue_market_id`, `series_id` or `market_status`
  column even though `pme.contracts.market.MarketVersion` has those fields, because they are
  facts about the `market` row and the claim deliberately excludes status: a routine close
  must not fire an amendment (anchor lines 781-782).
* `btree_gist` is created here because the `market_version_no_overlap` exclusion constraint
  does not exist without it (anchor line 235), and the extension is deliberately **not**
  dropped on the way down (D-P4-10): `IF NOT EXISTS` makes a re-upgrade free, dropping a
  database-wide extension is an operator action, and `downgrade base` would fail on any
  other object using a GiST opclass.

The four `dt`-partitioned bulk tables are revision 0002.
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import TSTZRANGE

revision: str = "0001"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# D-P4-04. Every DDL statement queues behind the lock it needs, and every writer that
# arrives after it queues behind the DDL, so a short timeout turns a pileup into a fast
# retryable failure. `SET LOCAL` scopes it to this revision's transaction, so it dies with
# the transaction instead of leaking onto the connection `env.py` hands to the next revision.
LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '3s'"

# Anchor line 235. Must run before `market_version`, whose EXCLUDE constraint needs the GiST
# equality operator classes on `text`.
CREATE_BTREE_GIST_SQL = "CREATE EXTENSION IF NOT EXISTS btree_gist"

# Hand-written: Alembic does not autogenerate exclusion constraints, and the name must match
# `pme.store.schema.MARKET_VERSION_NO_OVERLAP` exactly or `alembic check` reports drift.
MARKET_VERSION_NO_OVERLAP_SQL = (
    "ALTER TABLE market_version ADD CONSTRAINT market_version_no_overlap "
    "EXCLUDE USING gist (market_id WITH =, valid WITH &&)"
)


def upgrade() -> None:
    # A module constant, not caller input: `SET` takes no bind parameter.
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)
    # A module constant, not caller input: `CREATE EXTENSION` takes no bind parameter.
    # pi-lens-ignore: python-sql-injection
    op.execute(CREATE_BTREE_GIST_SQL)

    # --- identity: venue -> market -> version -> outcome ---------------------------------

    op.create_table(
        "venue_series",
        sa.Column("venue", sa.Text(), nullable=False),
        sa.Column("venue_id", sa.Text(), nullable=False),
        sa.Column("title", sa.Text(), server_default=sa.text("''"), nullable=False),
        sa.Column("category", sa.Text(), nullable=True),
        sa.Column("frequency", sa.Text(), nullable=True),
        sa.Column("market_type", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("venue", "venue_id", name="pk_venue_series"),
    )

    # `series_id` is a soft reference, not a foreign key: events and series arrive on
    # separate polls, so an FK would let ingest order reject a legal payload.
    op.create_table(
        "venue_event",
        sa.Column("venue", sa.Text(), nullable=False),
        sa.Column("venue_id", sa.Text(), nullable=False),
        sa.Column("series_id", sa.Text(), nullable=True),
        sa.Column("title", sa.Text(), server_default=sa.text("''"), nullable=False),
        sa.Column("category", sa.Text(), nullable=True),
        sa.Column("open_ts_ms", sa.BigInteger(), nullable=True),
        sa.Column("close_ts_ms", sa.BigInteger(), nullable=True),
        sa.Column("status", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("venue", "venue_id", name="pk_venue_event"),
    )

    op.create_table(
        "market",
        sa.Column("market_id", sa.Text(), nullable=False),
        sa.Column("venue", sa.Text(), nullable=False),
        sa.Column("venue_market_id", sa.Text(), nullable=False),
        sa.Column("venue_series_id", sa.Text(), nullable=True),
        sa.Column("market_type", sa.Text(), nullable=False),
        sa.Column("group_role", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("group_role IN ('MEMBER', 'WHOLE')", name="market_group_role_check"),
        sa.CheckConstraint(
            "status IN ('ACTIVE', 'CLOSED', 'RESOLVED', 'ARCHIVED')",
            name="market_status_check",
        ),
        sa.PrimaryKeyConstraint("market_id", name="pk_market"),
        sa.UniqueConstraint("venue", "venue_market_id", name="uq_market_venue_venue_market_id"),
    )
    op.create_index("ix_market_venue_status", "market", ["venue", "status"], unique=False)

    # SCD2: the live claim has `upper(valid) = 'infinity'`, and a new claim closes the old row
    # in the same transaction. Unpartitioned on purpose (plan remaining item 5): PostgreSQL
    # allows an exclusion constraint on a partitioned table only when every partition-key
    # column is compared for equality, which would weaken this to "no overlap per partition".
    op.create_table(
        "market_version",
        sa.Column("version_id", sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column("market_id", sa.Text(), nullable=False),
        sa.Column("valid", TSTZRANGE(), nullable=False),
        sa.Column("claim_hash", sa.Text(), nullable=False),
        sa.Column("market_type", sa.Text(), nullable=False),
        sa.Column("group_role", sa.Text(), nullable=False),
        sa.Column("comparator", sa.Text(), nullable=False),
        sa.Column("threshold_micros", sa.BigInteger(), nullable=True),
        sa.Column("deadline_ms", sa.BigInteger(), nullable=True),
        sa.Column("time_basis", sa.Text(), nullable=False),
        sa.Column("tick_micros", sa.BigInteger(), nullable=False),
        sa.Column("settlement_authority", sa.Text(), nullable=True),
        sa.Column(
            "settlement_authority_proxied",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
        ),
        sa.Column("rules_primary", sa.Text(), server_default=sa.text("''"), nullable=False),
        sa.Column("rules_secondary", sa.Text(), nullable=True),
        sa.CheckConstraint(
            "group_role IN ('MEMBER', 'WHOLE')", name="market_version_group_role_check"
        ),
        sa.CheckConstraint(
            "comparator IN ('EQ', 'GE', 'GT', 'LE', 'LT')",
            name="market_version_comparator_check",
        ),
        sa.CheckConstraint(
            "time_basis IN ('instant', 'close_of_period')",
            name="market_version_time_basis_check",
        ),
        sa.CheckConstraint(
            "lower_inc(valid) AND NOT upper_inc(valid)",
            name="market_version_valid_half_open_check",
        ),
        sa.CheckConstraint("tick_micros > 0", name="market_version_tick_micros_check"),
        sa.ForeignKeyConstraint(
            ["market_id"],
            ["market.market_id"],
            name="fk_market_version_market_id_market",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("version_id", name="pk_market_version"),
    )
    op.create_index("ix_market_version_claim_hash", "market_version", ["claim_hash"], unique=False)
    op.create_index(
        "ix_market_version_valid",
        "market_version",
        ["valid"],
        unique=False,
        postgresql_using="gist",
    )
    # `&&` assumes `[)`: the half-open CHECK above is what makes two touching versions not
    # overlap, so inclusivity is enforced rather than assumed here.
    # A module constant, not caller input: `ADD CONSTRAINT` takes no bind parameter.
    # pi-lens-ignore: python-sql-injection
    op.execute(MARKET_VERSION_NO_OVERLAP_SQL)

    op.create_table(
        "outcome",
        sa.Column("market_id", sa.Text(), nullable=False),
        sa.Column("outcome_index", sa.Integer(), nullable=False),
        sa.Column("label", sa.Text(), nullable=False),
        sa.Column("token_id", sa.Text(), nullable=True),
        sa.Column("condition_id", sa.Text(), nullable=True),
        sa.CheckConstraint("outcome_index >= 0", name="outcome_outcome_index_check"),
        sa.ForeignKeyConstraint(
            ["market_id"],
            ["market.market_id"],
            name="fk_outcome_market_id_market",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("market_id", "outcome_index", name="pk_outcome"),
    )
    # Partial rather than plain UNIQUE: most Polymarket rows carry no `token_id`, and a plain
    # UNIQUE would be inert for them while still allowing duplicate ids to be inserted.
    op.create_index(
        "uq_outcome_token_id",
        "outcome",
        ["token_id"],
        unique=True,
        postgresql_where=sa.text("token_id IS NOT NULL"),
    )
    op.create_index(
        "ix_outcome_condition_id",
        "outcome",
        ["condition_id"],
        unique=False,
        postgresql_where=sa.text("condition_id IS NOT NULL"),
    )

    # --- operations ----------------------------------------------------------------------

    op.create_table(
        "book_head",
        sa.Column("venue", sa.Text(), nullable=False),
        sa.Column("market_id", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        # 0 and 1_000_000 are real prices; NULL is an absent side and never a zero.
        sa.Column("best_bid_micros", sa.BigInteger(), nullable=True),
        sa.Column("best_ask_micros", sa.BigInteger(), nullable=True),
        sa.Column("seq_or_hash", sa.Text(), nullable=True),
        sa.Column("ts_exchange_ms", sa.BigInteger(), nullable=True),
        sa.Column("ts_recv_ms", sa.BigInteger(), nullable=False),
        sa.Column("age_ms", sa.BigInteger(), nullable=True),
        sa.Column("age_basis", sa.Text(), server_default=sa.text("'RECEIVE'"), nullable=False),
        sa.Column("crossed", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("source", sa.Text(), nullable=False),
        sa.Column("reason", sa.Text(), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "status IN ('LIVE', 'RESYNCING', 'INCOMPLETE', 'STALE', 'CLOSED')",
            name="book_head_status_check",
        ),
        sa.CheckConstraint("source IN ('KEYFRAME', 'DELTA')", name="book_head_source_check"),
        # Nullable, and `NULL IN (...)` is unknown rather than false, so an absent reason
        # passes.
        sa.CheckConstraint(
            "reason IN ('NO_BOOK', 'MISSING_SIDE', 'SEQ_GAP', 'HASH_MISMATCH', 'RESYNCING', "
            "'STALE_BOOK', 'STALE_SKEW', 'CROSSED_BOOK', 'TICK_UNKNOWN', 'FEE_UNKNOWN', "
            "'UNKNOWN_FEE_SCHEME', 'UNKNOWN_CONVERSION_FEE', 'CLIP_EXCEEDS_DEPTH', "
            "'MARKET_CLOSED', 'SCALAR_OR_COMBO', 'MATCH_TIER_NOT_AUTO', 'RULE_AMENDED', "
            "'CLOCK_REGRESSION', 'VENUE_MAINTENANCE', 'POST_PROPOSAL_CHALLENGE', "
            "'PRICE_BELOW_TICK', 'TICK_OFF_GRID', 'SETTLEMENT_DIVERGENCE', "
            "'LEG_SEQUENCE_RISK', 'HAIRCUT_UNSET', 'AGE_UNVERIFIABLE', "
            "'RULE_AMENDMENT', 'ENGINE_RESTART', 'DEADLINE_INFERRED')",
            name="book_head_reason_check",
        ),
        sa.CheckConstraint("age_basis IN ('VENUE', 'RECEIVE')", name="book_head_age_basis_check"),
        sa.CheckConstraint(
            "best_bid_micros BETWEEN 0 AND 1000000", name="book_head_best_bid_micros_check"
        ),
        sa.CheckConstraint(
            "best_ask_micros BETWEEN 0 AND 1000000", name="book_head_best_ask_micros_check"
        ),
        sa.CheckConstraint("ts_recv_ms >= 0", name="book_head_ts_recv_ms_check"),
        sa.CheckConstraint("age_ms >= 0", name="book_head_age_ms_check"),
        sa.PrimaryKeyConstraint("venue", "market_id", name="pk_book_head"),
    )
    # Anchor line 256. Delivery reads the unhealthy heads, which are the minority, so the
    # index is a fraction of the table instead of the table.
    op.create_index(
        "ix_book_head_not_live",
        "book_head",
        ["status"],
        unique=False,
        postgresql_where=sa.text("status <> 'LIVE'"),
    )

    # `request_hash` and no response body: a retry is checked for "same request", and the
    # answer is recomputed rather than replayed from a table with no expiry discipline.
    op.create_table(
        "idempotency_key",
        sa.Column("scope", sa.Text(), nullable=False),
        sa.Column("key", sa.Text(), nullable=False),
        sa.Column("request_hash", sa.Text(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("scope", "key", name="pk_idempotency_key"),
    )

    # `partition_key`, not `partition`: the latter is a reserved word, so every query would
    # have to quote it.
    op.create_table(
        "pipeline_check",
        sa.Column("check_name", sa.Text(), nullable=False),
        sa.Column("partition_key", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("last_success_ms", sa.BigInteger(), nullable=True),
        sa.Column("lag_ms", sa.BigInteger(), nullable=True),
        sa.Column("items_seen", sa.BigInteger(), nullable=True),
        sa.Column("items_expected", sa.BigInteger(), nullable=True),
        sa.Column("completeness_micros", sa.BigInteger(), nullable=True),
        sa.Column("degraded_reason", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("lag_ms >= 0", name="pipeline_check_lag_ms_check"),
        sa.CheckConstraint(
            "completeness_micros BETWEEN 0 AND 1000000",
            name="pipeline_check_completeness_micros_check",
        ),
        sa.UniqueConstraint(
            "check_name", "partition_key", name="uq_pipeline_check_check_name_partition_key"
        ),
    )


def downgrade() -> None:
    """Drop the eight tables in exact reverse dependency order (D-P4-10).

    `btree_gist` is deliberately left installed: `IF NOT EXISTS` makes the re-upgrade free,
    dropping a database-wide extension is an operator action rather than a schema rollback,
    and `downgrade base` would fail on any other object that uses a GiST operator class.

    `DROP TABLE` removes each table's indexes and the `market_version_no_overlap` exclusion
    constraint with it, so no separate `drop_index` is needed.
    """
    # A module constant, not caller input: `SET` takes no bind parameter.
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)

    op.drop_table("pipeline_check")
    op.drop_table("idempotency_key")
    op.drop_table("book_head")
    op.drop_table("outcome")
    op.drop_table("market_version")
    op.drop_table("market")
    op.drop_table("venue_event")
    op.drop_table("venue_series")
