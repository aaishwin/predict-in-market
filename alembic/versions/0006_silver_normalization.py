from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0006"
down_revision: str | Sequence[str] | None = "0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '3s'"

# No backfill: market_version holds no rows before Phase 10. Adding a NOT NULL column with no
# default to an empty table is a metadata-only ALTER in PostgreSQL 11+.
ADD_CLAUSE_HASH_SQL = "ALTER TABLE market_version ADD COLUMN clause_hash TEXT NOT NULL"
ADD_CLAUSE_HASH_CHECK_SQL = (
    "ALTER TABLE market_version ADD CONSTRAINT market_version_clause_hash_check "
    "CHECK (clause_hash ~ '^v[0-9]+:[0-9a-f]{64}$')"
)
DROP_CLAUSE_HASH_CHECK_SQL = (
    "ALTER TABLE market_version DROP CONSTRAINT market_version_clause_hash_check"
)
DROP_CLAUSE_HASH_SQL = "ALTER TABLE market_version DROP COLUMN clause_hash"

# No backfill: market_version is empty before Phase 10, and the nullable column is
# metadata-only in PostgreSQL 11+.
ADD_CAP_THRESHOLD_SQL = "ALTER TABLE market_version ADD COLUMN cap_threshold_micros BIGINT"
DROP_CAP_THRESHOLD_SQL = "ALTER TABLE market_version DROP COLUMN cap_threshold_micros"
DROP_COMPARATOR_CHECK_SQL = (
    "ALTER TABLE market_version DROP CONSTRAINT market_version_comparator_check"
)
ADD_COMPARATOR_CHECK_SQL = (
    "ALTER TABLE market_version ADD CONSTRAINT market_version_comparator_check "
    "CHECK (comparator IN ('EQ', 'GE', 'GT', 'LE', 'LT', 'BETWEEN'))"
)
RESTORE_COMPARATOR_CHECK_SQL = (
    "ALTER TABLE market_version ADD CONSTRAINT market_version_comparator_check "
    "CHECK (comparator IN ('EQ', 'GE', 'GT', 'LE', 'LT'))"
)
ADD_CAP_THRESHOLD_CHECK_SQL = (
    "ALTER TABLE market_version ADD CONSTRAINT market_version_cap_threshold_micros_check "
    "CHECK ((comparator = 'BETWEEN' AND threshold_micros IS NOT NULL "
    "AND cap_threshold_micros IS NOT NULL AND threshold_micros < cap_threshold_micros) "
    "OR (comparator <> 'BETWEEN' AND cap_threshold_micros IS NULL))"
)
DROP_CAP_THRESHOLD_CHECK_SQL = (
    "ALTER TABLE market_version DROP CONSTRAINT market_version_cap_threshold_micros_check"
)


def upgrade() -> None:
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(ADD_CLAUSE_HASH_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(ADD_CLAUSE_HASH_CHECK_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(ADD_CAP_THRESHOLD_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_COMPARATOR_CHECK_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(ADD_COMPARATOR_CHECK_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(ADD_CAP_THRESHOLD_CHECK_SQL)

    op.create_table(
        "dead_letter",
        sa.Column("venue", sa.Text(), nullable=False),
        sa.Column("payload_sha256", sa.Text(), nullable=False),
        sa.Column("venue_market_id", sa.Text(), nullable=True),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column("detail", sa.Text(), nullable=False),
        sa.Column("object_key", sa.Text(), nullable=False),
        sa.Column("bronze_object_key", sa.Text(), nullable=True),
        sa.Column("ts_recv_ms", sa.BigInteger(), nullable=False),
        sa.Column("replayed_at", sa.DateTime(timezone=True), nullable=True),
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
        sa.CheckConstraint(
            "payload_sha256 ~ '^[0-9a-f]{64}$'",
            name="dead_letter_payload_sha256_check",
        ),
        sa.CheckConstraint(
            "reason IN ('PAGE_NOT_DECODABLE', 'MISSING_REQUIRED_FIELD', 'WRONG_FIELD_TYPE', "
            "'UNSUPPORTED_MARKET_TYPE', 'UNKNOWN_TICK', 'UNKNOWN_STATUS', 'INVALID_CLAIM', "
            "'IDENTITY_UNRESOLVED')",
            name="dead_letter_reason_check",
        ),
        sa.CheckConstraint("ts_recv_ms >= 0", name="dead_letter_ts_recv_ms_check"),
        sa.PrimaryKeyConstraint("venue", "payload_sha256", name="pk_dead_letter"),
    )


def downgrade() -> None:
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)

    op.drop_table("dead_letter")
    # A BETWEEN row cannot survive downgrade; market_version is empty before Phase 10.
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_CAP_THRESHOLD_CHECK_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_COMPARATOR_CHECK_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(RESTORE_COMPARATOR_CHECK_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_CAP_THRESHOLD_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_CLAUSE_HASH_CHECK_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_CLAUSE_HASH_SQL)
