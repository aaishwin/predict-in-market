"""Phase 4 schema v3: the `VENUE` age-basis default and the book digest format check.

Two corrections to what 0001 and 0002 built, both visible in `pme.store.schema`:

* `book_head.age_basis` defaulted to `'RECEIVE'`. D-07 says receive time is not an age and
  that a payload carrying no venue timestamp is `NOT_COMPUTED/AGE_UNVERIFIABLE`, so the
  column default becomes `'VENUE'`. A writer that omits the column now stores the basis
  the freshness gate is defined against, instead of a transport age that passes it.
* `book_snapshot_index.sha256` had no format check, while `raw_segment.sha256` has carried
  `~ '^[0-9a-f]{64}$'` since 0002. The digest is the only proof that the object at
  `object_key` is the book the row describes, so a malformed one is refused the same way.
  The column stays nullable: a delta row may carry no object of its own, and `NULL` passes
  the check because `NULL ~ ...` is unknown rather than false.

Adding a `CHECK` to a partitioned parent recurses to its existing children, so no child
name appears here. The literal list is frozen in this file rather than computed, for the
reason 0001 and 0002 state (D-P4-08).
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0003"
down_revision: str | Sequence[str] | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# D-P4-04. Same reason as 0001 and 0002: a DDL statement queued behind a long query blocks
# every writer that arrives after it. `SET LOCAL` scopes this to the revision's transaction.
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
    # Module constants, not caller input: these statements take no bind parameter.
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(SET_AGE_BASIS_DEFAULT_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(SHA256_CHECK_SQL)


def downgrade() -> None:
    """Restore the `RECEIVE` default and drop the check, leaving 0002's shape."""
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_SHA256_CHECK_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(RESTORE_AGE_BASIS_DEFAULT_SQL)
