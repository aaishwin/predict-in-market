from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0002"
down_revision: str | Sequence[str] | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '3s'"


def upgrade() -> None:
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)

    op.create_table(
        "raw_segment",
        sa.Column("dt", sa.Date(), nullable=False),
        sa.Column("venue", sa.Text(), nullable=False),
        sa.Column("channel", sa.Text(), nullable=False),
        sa.Column("sha256", sa.Text(), nullable=False),
        sa.Column("object_key", sa.Text(), nullable=False),
        sa.Column("byte_size", sa.BigInteger(), nullable=False),
        sa.Column("row_count", sa.BigInteger(), nullable=False),
        sa.Column("first_ts_ms", sa.BigInteger(), nullable=True),
        sa.Column("last_ts_ms", sa.BigInteger(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("sha256 ~ '^[0-9a-f]{64}$'", name="raw_segment_sha256_check"),
        sa.CheckConstraint("byte_size >= 0", name="raw_segment_byte_size_check"),
        sa.CheckConstraint("row_count >= 0", name="raw_segment_row_count_check"),
        sa.UniqueConstraint(
            "venue", "channel", "sha256", "dt", name="uq_raw_segment_venue_channel_sha256_dt"
        ),
        postgresql_partition_by="RANGE (dt)",
    )

    op.create_table(
        "book_snapshot_index",
        sa.Column("dt", sa.Date(), nullable=False),
        sa.Column("venue", sa.Text(), nullable=False),
        sa.Column("market_id", sa.Text(), nullable=False),
        sa.Column("conn_epoch", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("seq_or_hash", sa.Text(), nullable=False),
        sa.Column("ts_recv_ms", sa.BigInteger(), nullable=False),
        sa.Column("ts_exchange_ms", sa.BigInteger(), nullable=True),
        sa.Column("best_bid_micros", sa.BigInteger(), nullable=True),
        sa.Column("best_ask_micros", sa.BigInteger(), nullable=True),
        sa.Column("crossed", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("source", sa.Text(), nullable=False),
        sa.Column("object_key", sa.Text(), nullable=False),
        sa.Column("sha256", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "status IN ('LIVE', 'RESYNCING', 'INCOMPLETE', 'STALE', 'CLOSED')",
            name="book_snapshot_index_status_check",
        ),
        sa.CheckConstraint(
            "source IN ('KEYFRAME', 'DELTA')", name="book_snapshot_index_source_check"
        ),
        sa.CheckConstraint(
            "best_bid_micros BETWEEN 0 AND 1000000",
            name="book_snapshot_index_best_bid_micros_check",
        ),
        sa.CheckConstraint(
            "best_ask_micros BETWEEN 0 AND 1000000",
            name="book_snapshot_index_best_ask_micros_check",
        ),
        sa.CheckConstraint("ts_recv_ms >= 0", name="book_snapshot_index_ts_recv_ms_check"),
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
    op.create_index(
        "ix_book_snapshot_index_venue_market_id_ts_recv_ms",
        "book_snapshot_index",
        ["venue", "market_id", sa.literal_column("ts_recv_ms DESC")],
        unique=False,
    )

    op.create_table(
        "trade",
        sa.Column("dt", sa.Date(), nullable=False),
        sa.Column("venue", sa.Text(), nullable=False),
        sa.Column("market_id", sa.Text(), nullable=False),
        sa.Column("outcome_index", sa.Integer(), nullable=False),
        sa.Column("price_micros", sa.BigInteger(), nullable=False),
        sa.Column("qty_micros", sa.BigInteger(), nullable=False),
        sa.Column("qty_basis", sa.Text(), nullable=False),
        sa.Column("taker_side", sa.Text(), nullable=False),
        sa.Column("ts_exchange_ms", sa.BigInteger(), nullable=True),
        sa.Column("ts_recv_ms", sa.BigInteger(), nullable=False),
        sa.Column("venue_trade_id", sa.Text(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("outcome_index >= 0", name="trade_outcome_index_check"),
        sa.CheckConstraint("price_micros BETWEEN 0 AND 1000000", name="trade_price_micros_check"),
        sa.CheckConstraint("qty_micros >= 0", name="trade_qty_micros_check"),
        sa.CheckConstraint(
            "qty_basis IN ('contract', 'share', 'notional_micros')", name="trade_qty_basis_check"
        ),
        sa.CheckConstraint("taker_side IN ('buy', 'sell')", name="trade_taker_side_check"),
        sa.CheckConstraint("ts_recv_ms >= 0", name="trade_ts_recv_ms_check"),
        sa.UniqueConstraint(
            "venue", "venue_trade_id", "dt", name="uq_trade_venue_venue_trade_id_dt"
        ),
        postgresql_partition_by="RANGE (dt)",
    )
    op.create_index(
        "ix_trade_venue_market_id_ts_recv_ms",
        "trade",
        ["venue", "market_id", sa.literal_column("ts_recv_ms DESC")],
        unique=False,
    )
    op.create_index(
        "ix_trade_ts_recv_ms_brin",
        "trade",
        ["ts_recv_ms"],
        unique=False,
        postgresql_using="brin",
    )

    op.create_table(
        "resolution",
        sa.Column("dt", sa.Date(), nullable=False),
        sa.Column("venue", sa.Text(), nullable=False),
        sa.Column("market_id", sa.Text(), nullable=False),
        sa.Column("observed_at_ms", sa.BigInteger(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("payouts_micro_usdc", sa.ARRAY(sa.BigInteger()), nullable=False),
        sa.Column("settlement_value_micros", sa.BigInteger(), nullable=True),
        sa.Column("settlement_ts_ms", sa.BigInteger(), nullable=True),
        sa.Column("symmetric_payout", sa.Boolean(), nullable=True),
        sa.Column("resolution_source", sa.Text(), nullable=True),
        sa.Column("proposed_price", sa.BigInteger(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "coalesce(array_length(payouts_micro_usdc, 1), 0) = 2",
            name="resolution_payouts_micro_usdc_check",
        ),
        sa.CheckConstraint("observed_at_ms >= 0", name="resolution_observed_at_ms_check"),
        sa.CheckConstraint(
            "proposed_price BETWEEN 0 AND 1000000", name="resolution_proposed_price_check"
        ),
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


def downgrade() -> None:
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)

    op.drop_table("resolution")
    op.drop_table("trade")
    op.drop_table("book_snapshot_index")
    op.drop_table("raw_segment")
