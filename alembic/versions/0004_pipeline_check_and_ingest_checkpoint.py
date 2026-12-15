from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0004"
down_revision: str | Sequence[str] | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '3s'"

ADD_OBSERVED_AT_MS_SQL = "ALTER TABLE pipeline_check ADD COLUMN observed_at_ms BIGINT"
BACKFILL_OBSERVED_AT_MS_SQL = (
    "UPDATE pipeline_check "
    "SET observed_at_ms = (extract(epoch from created_at) * 1000)::bigint "
    "WHERE observed_at_ms IS NULL"
)
SET_OBSERVED_AT_MS_NOT_NULL_SQL = (
    "ALTER TABLE pipeline_check ALTER COLUMN observed_at_ms SET NOT NULL"
)
ADD_MODE_SQL = "ALTER TABLE pipeline_check ADD COLUMN mode TEXT NOT NULL DEFAULT 'LIVE'"
ADD_MODE_CHECK_SQL = (
    "ALTER TABLE pipeline_check ADD CONSTRAINT pipeline_check_mode_check "
    "CHECK (mode IN ('LIVE', 'DELAYED', 'REPLAY', 'BACKFILL'))"
)
DROP_OLD_UNIQUE_SQL = (
    "ALTER TABLE pipeline_check DROP CONSTRAINT uq_pipeline_check_check_name_partition_key"
)
ADD_NEW_UNIQUE_SQL = (
    "ALTER TABLE pipeline_check "
    "ADD CONSTRAINT uq_pipeline_check_check_name_partition_key_observed_at_ms "
    "UNIQUE (check_name, partition_key, observed_at_ms)"
)
CREATE_INDEX_SQL = (
    "CREATE INDEX ix_pipeline_check_check_name_observed_at_ms "
    "ON pipeline_check (check_name, observed_at_ms DESC)"
)

DROP_INDEX_SQL = "DROP INDEX ix_pipeline_check_check_name_observed_at_ms"
DROP_NEW_UNIQUE_SQL = (
    "ALTER TABLE pipeline_check "
    "DROP CONSTRAINT uq_pipeline_check_check_name_partition_key_observed_at_ms"
)
RESTORE_OLD_UNIQUE_SQL = (
    "ALTER TABLE pipeline_check "
    "ADD CONSTRAINT uq_pipeline_check_check_name_partition_key "
    "UNIQUE (check_name, partition_key)"
)
DROP_MODE_CHECK_SQL = "ALTER TABLE pipeline_check DROP CONSTRAINT pipeline_check_mode_check"
DROP_MODE_SQL = "ALTER TABLE pipeline_check DROP COLUMN mode"
DROP_OBSERVED_AT_MS_SQL = "ALTER TABLE pipeline_check DROP COLUMN observed_at_ms"


def upgrade() -> None:
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(ADD_OBSERVED_AT_MS_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(BACKFILL_OBSERVED_AT_MS_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(SET_OBSERVED_AT_MS_NOT_NULL_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(ADD_MODE_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(ADD_MODE_CHECK_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_OLD_UNIQUE_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(ADD_NEW_UNIQUE_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(CREATE_INDEX_SQL)

    op.create_table(
        "ingest_checkpoint",
        sa.Column("venue", sa.Text(), nullable=False),
        sa.Column("endpoint", sa.Text(), nullable=False),
        sa.Column("canonical_query", sa.Text(), nullable=False),
        sa.Column("cursor", sa.Text(), nullable=True),
        sa.Column("last_fingerprint", sa.Text(), nullable=True),
        sa.Column("pages", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("updated_at_ms", sa.BigInteger(), nullable=False),
        sa.Column("completed_at_ms", sa.BigInteger(), nullable=True),
        sa.CheckConstraint("pages >= 0", name="ingest_checkpoint_pages_check"),
        sa.CheckConstraint("updated_at_ms >= 0", name="ingest_checkpoint_updated_at_ms_check"),
        sa.CheckConstraint("completed_at_ms >= 0", name="ingest_checkpoint_completed_at_ms_check"),
        sa.PrimaryKeyConstraint(
            "venue",
            "endpoint",
            "canonical_query",
            name="pk_ingest_checkpoint",
        ),
    )


def downgrade() -> None:
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)

    op.drop_table("ingest_checkpoint")
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_INDEX_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_NEW_UNIQUE_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(RESTORE_OLD_UNIQUE_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_MODE_CHECK_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_MODE_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_OBSERVED_AT_MS_SQL)
