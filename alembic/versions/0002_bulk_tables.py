"""Phase 4 schema v2: the four `dt`-partitioned parents, with zero children.

`raw_segment` (monthly), `book_snapshot_index` (daily), `trade` (daily) and `resolution`
(monthly) are declared `PARTITION BY RANGE (dt)` here and left childless on purpose.
Children are created by `pme.store.partitions.partition_maintenance`, which is part of the
deploy, not a follow-up: a deploy that runs `upgrade head` without calling maintenance
leaves each parent childless and the first `INSERT` fails with "no partition of relation …
found for row". `alembic/env.py`'s `include_name` fence is what keeps those children from
being read as drift by the next autogenerate.

Why every `UNIQUE` below carries `dt`: PostgreSQL rejects a unique constraint on a
partitioned table that omits the partition key, so idempotency is per partition. `dt` must
therefore be derived from the row's own event time, never from `now()`, or a retry crossing
midnight duplicates (D-P4-05).

No reloptions and no tuning constants are set here (D-P4-09). `CREATE TABLE … PARTITION OF`
copies the parent's storage parameters at creation **only**, so changing one later means an
`ALTER` per child, each taking `ACCESS EXCLUSIVE` on the parent. The rule that follows is
written here because this is where the next person will look for a missing `WITH (...)`
clause: **tune the parent before the child exists, never after.** Nothing is justified at
this volume, so nothing is set.

The enum-backed `CHECK` literals are frozen in this file for the same reason as in 0001
(D-P4-08): a revision is a record of what was built, not a computation of what the enums
say today.

`downgrade()` drops the four parents by name. A parent drop takes its children with it, and
the names are literal tables that exist in `pme.store.schema.metadata`, which is what the
CI source gate in `tests/store/test_migrations.py` checks; a child name would fail it.
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0002"
down_revision: str | Sequence[str] | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# D-P4-04. Same reason as 0001: a DDL statement queued behind a long query blocks every
# writer that arrives after it. `SET LOCAL` scopes this to the revision's transaction.
LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '3s'"


def upgrade() -> None:
    # A module constant, not caller input: `SET` takes no bind parameter.
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)

    # No primary key: on a partitioned table it would have to include `dt`, and the
    # idempotency key below already does the identifying.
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
        # NOT NULL DEFAULT 0: Polymarket publishes no connection epoch, and a NULL would
        # make the unique key below inert for every Polymarket row.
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
        # Named short rather than after all five columns: the five-column name is 64 bytes and
        # PostgreSQL truncates identifiers at 63, silently producing an unpredictable name.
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
    # Anchor line 252: the window scan is per market, newest first.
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
        # Every quantity carries its basis: a 100-contract Kalshi clip and a 100-share
        # Polymarket clip must not collide on the same arbiter key.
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
    # Anchor line 253: a market's recent prints, plus a BRIN for "this time window" scans.
    # BRIN suits `ts_recv_ms` because it is append-monotonic, so its block summaries are
    # narrow and the index costs a fraction of a B-tree on a high-write table.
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
        # Micro-USDC per share, two payouts: 0, 500_000 or 1_000_000 for a binary market.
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
    """Drop the four parents in reverse order; a parent drop takes its children with it."""
    # A module constant, not caller input: `SET` takes no bind parameter.
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)

    op.drop_table("resolution")
    op.drop_table("trade")
    op.drop_table("book_snapshot_index")
    op.drop_table("raw_segment")
