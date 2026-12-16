from collections.abc import Sequence

from alembic import op

revision: str = "0005"
down_revision: str | Sequence[str] | None = "0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '3s'"

# No backfill: the canonical tables hold no rows before Phase 9, and nullable columns plus
# constant defaults on NOT NULL columns make every ADD COLUMN metadata-only in PostgreSQL 11+.
ADD_VENUE_EVENT_COLUMNS_SQL = (
    "ALTER TABLE venue_event "
    "ADD COLUMN enable_neg_risk BOOLEAN, "
    "ADD COLUMN neg_risk_augmented BOOLEAN, "
    "ADD COLUMN mutually_exclusive BOOLEAN, "
    "ADD COLUMN collateral_return_type TEXT"
)
ADD_MARKET_COLUMNS_SQL = (
    "ALTER TABLE market "
    "ADD COLUMN venue_event_id TEXT, "
    "ADD COLUMN question_id TEXT, "
    "ADD COLUMN neg_risk_market_id TEXT, "
    "ADD COLUMN neg_risk_request_id TEXT, "
    "ADD COLUMN group_cardinality INTEGER NOT NULL DEFAULT 1, "
    "ADD COLUMN group_semantics TEXT NOT NULL DEFAULT 'independent'"
)
ADD_GROUP_SEMANTICS_CHECK_SQL = (
    "ALTER TABLE market ADD CONSTRAINT market_group_semantics_check "
    "CHECK (group_semantics IN ('one_yes', 'independent'))"
)
ADD_GROUP_ROLE_CARDINALITY_CHECK_SQL = (
    "ALTER TABLE market ADD CONSTRAINT market_group_role_cardinality_check "
    "CHECK ((group_role = 'WHOLE' AND group_cardinality = 1) "
    "OR (group_role = 'MEMBER' AND group_cardinality >= 2))"
)

DROP_GROUP_ROLE_CARDINALITY_CHECK_SQL = (
    "ALTER TABLE market DROP CONSTRAINT market_group_role_cardinality_check"
)
DROP_GROUP_SEMANTICS_CHECK_SQL = "ALTER TABLE market DROP CONSTRAINT market_group_semantics_check"
DROP_MARKET_COLUMNS_SQL = (
    "ALTER TABLE market "
    "DROP COLUMN group_semantics, "
    "DROP COLUMN group_cardinality, "
    "DROP COLUMN neg_risk_request_id, "
    "DROP COLUMN neg_risk_market_id, "
    "DROP COLUMN question_id, "
    "DROP COLUMN venue_event_id"
)
DROP_VENUE_EVENT_COLUMNS_SQL = (
    "ALTER TABLE venue_event "
    "DROP COLUMN collateral_return_type, "
    "DROP COLUMN mutually_exclusive, "
    "DROP COLUMN neg_risk_augmented, "
    "DROP COLUMN enable_neg_risk"
)


def upgrade() -> None:
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(ADD_VENUE_EVENT_COLUMNS_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(ADD_MARKET_COLUMNS_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(ADD_GROUP_SEMANTICS_CHECK_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(ADD_GROUP_ROLE_CARDINALITY_CHECK_SQL)


def downgrade() -> None:
    # pi-lens-ignore: python-sql-injection
    op.execute(LOCK_TIMEOUT_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_GROUP_ROLE_CARDINALITY_CHECK_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_GROUP_SEMANTICS_CHECK_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_MARKET_COLUMNS_SQL)
    # pi-lens-ignore: python-sql-injection
    op.execute(DROP_VENUE_EVENT_COLUMNS_SQL)
