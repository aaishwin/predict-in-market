from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import TSTZRANGE

revision: str = "0001"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '3s'"

CREATE_BTREE_GIST_SQL = "CREATE EXTENSION IF NOT EXISTS btree_gist"

MARKET_VERSION_NO_OVERLAP_SQL = (
    "ALTER TABLE market_version ADD CONSTRAINT market_version_no_overlap "
    "EXCLUDE USING gist (market_id WITH =, valid WITH &&)"
)


def upgrade() -> None:
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(CREATE_BTREE_GIST_SQL)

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

    op.create_table(
        "book_head",
        sa.Column("venue", sa.Text(), nullable=False),
        sa.Column("market_id", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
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
    op.create_index(
        "ix_book_head_not_live",
        "book_head",
        ["status"],
        unique=False,
        postgresql_where=sa.text("status <> 'LIVE'"),
    )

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
