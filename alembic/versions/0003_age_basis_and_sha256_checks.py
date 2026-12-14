from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0003"
down_revision: str | Sequence[str] | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '3s'"

SET_AGE_BASIS_DEFAULT_SQL = "ALTER TABLE book_head ALTER COLUMN age_basis SET DEFAULT 'VENUE'"
RESTORE_AGE_BASIS_DEFAULT_SQL = "ALTER TABLE book_head ALTER COLUMN age_basis SET DEFAULT 'RECEIVE'"

SHA256_CHECK_SQL = (
    "ALTER TABLE book_snapshot_index ADD CONSTRAINT book_snapshot_index_sha256_check "
    "CHECK (sha256 ~ '^[0-9a-f]{64}$')"
)
DROP_SHA256_CHECK_SQL = (
    "ALTER TABLE book_snapshot_index DROP CONSTRAINT book_snapshot_index_sha256_check"
)


def upgrade() -> None:
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(SET_AGE_BASIS_DEFAULT_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(SHA256_CHECK_SQL)


def downgrade() -> None:
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_SHA256_CHECK_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(RESTORE_AGE_BASIS_DEFAULT_SQL)
