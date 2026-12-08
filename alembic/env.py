"""Alembic environment: one `MetaData`, one DSN from the environment, one fence.

Decisions this file implements, from
`plans/regarding-plans-task-architect-prediction-market-plan.md`: D-P4-01 (fence),
D-P4-04 (`lock_timeout`), D-P4-07 (`schema`, never `settings`).

There is no `include_object` skip, and that is a measurement rather than an omission
(remaining item 2). Against PostgreSQL 14.23 with `metadata.create_all` having built the
tables, `alembic.autogenerate.compare_metadata` returned zero entries although
`pg_index` holds `market_version_no_overlap`; Alembic 1.20.1 reflects a constraint-backed
index with `duplicates_constraint` set and compares it as that constraint, so it proposes
neither `drop_index` nor `create_index` for it. If a later Alembic starts proposing one,
the fix is an `include_object` that skips that single index name and reports `True` for
every other object — never a table-level or `type_`-wide skip, which would hide real
drift.

`pme.store.schema` is imported and `pme.platform.settings` is deliberately not.
`Settings` is constructed at import and carries five keys with no default, so importing it
would make `alembic upgrade head` fail for five unrelated reasons in a CI job that sets
only `POSTGRES_DSN` and `REDIS_URL` (D-P4-07). A migration needs one connection string.

`include_name` is the fence. Alembic reflects `pg_class`, so a child created by
`partition_maintenance` — `trade_2026_03_02`, `raw_segment_2026_03` — looks like a table
absent from `MetaData`, and the next autogenerate emits `op.drop_table(...)` against a
partition holding captured trades. Children are recognised by the registry's per-cadence
name rules (`pme.store.partitions.is_partition_child`), not by the anchor's monthly-only
regex at line 579, which misses the daily children `trade` and `book_snapshot_index`
(D-P4-01).

`compare_type` stays on and `compare_server_default` stays at its default (`True`): the
drift check in task 6 depends on both, so neither is relaxed to make `alembic check` green.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from logging.config import fileConfig

import sqlalchemy as sa
from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection

from pme.store.schema import is_partition_child, metadata

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = metadata

# Fail-closed name for the one variable a migration reads (D-P4-07).
DSN_VARIABLE = "POSTGRES_DSN"

# D-P4-04. Every DDL statement queues behind the lock it needs, and every writer that
# arrives after it then queues behind the DDL. A short timeout turns that pileup into a
# fast, retryable failure instead of a capture stall. Kept in step with
# `pme.store.partitions`, which sets the same value on the maintenance connection.
LOCK_TIMEOUT_SQL = "SET lock_timeout = '3s'"

_POSTGRES_PREFIX = "postgresql://"
_PSYCOPG_PREFIX = "postgresql+psycopg://"


def include_name(
    name: str | None, type_: str, parent_names: Mapping[str, str | None] | None
) -> bool:
    """False for a partition child, so autogenerate cannot propose dropping one (D-P4-01)."""
    if type_ != "table":
        return True
    return not is_partition_child(name or "")


def dsn() -> str:
    """`POSTGRES_DSN`, fail-closed: no default, and the error names the variable.

    Same rule as `pme.platform.settings`: a missing fail-closed key kills the process
    instead of producing a wrong target. Here the wrong target is another database.
    """
    value = os.environ.get(DSN_VARIABLE)
    if not value:
        raise RuntimeError(
            f"{DSN_VARIABLE} is not set. Alembic reads the connection string from the "
            f"environment and has no default, so an unset {DSN_VARIABLE} fails here "
            f"rather than migrating whichever database a fallback would name."
        )
    return _for_sqlalchemy(value)


def _for_sqlalchemy(value: str) -> str:
    """`postgresql://` becomes `postgresql+psycopg://`, and only that.

    SQLAlchemy resolves a bare `postgresql://` to psycopg2, which this project does not
    install: the runtime store drives psycopg 3 straight against the same plain DSN
    (`src/pme/api/app.py`). The rewrite lives only here, because Alembic is the only
    SQLAlchemy consumer; hoist it into the store the day a second one appears (D-P4-07).
    """
    if not value.startswith(_POSTGRES_PREFIX):
        return value
    return _PSYCOPG_PREFIX + value[len(_POSTGRES_PREFIX) :]


def _configure_options() -> dict[str, object]:
    """The options both modes share, so the offline dump compares what the online run does.

    `context.configure` takes them as separate keyword arguments, which a
    `dict[str, object]` cannot be matched against statically, so both call sites carry the
    narrow `arg-type` ignore rather than repeating these three options twice.
    """
    return {
        "target_metadata": target_metadata,
        "compare_type": True,
        "include_name": include_name,
    }


def run_migrations_offline() -> None:
    """`alembic upgrade --sql`: the DDL as text, so a reviewer can read it before a deploy."""
    context.configure(
        url=dsn(),
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        **_configure_options(),  # type: ignore[arg-type]
    )

    with context.begin_transaction():
        # A module constant, not caller input: `SET lock_timeout` takes no bind parameter.
        # pi-lens-ignore: python-sql-injection
        context.execute(LOCK_TIMEOUT_SQL)
        context.run_migrations()


def run_migrations_online() -> None:
    engine = sa.create_engine(dsn(), poolclass=pool.NullPool)

    with engine.connect() as connection:
        _set_lock_timeout(connection)
        context.configure(connection=connection, **_configure_options())  # type: ignore[arg-type]

        with context.begin_transaction():
            context.run_migrations()


def _set_lock_timeout(connection: Connection) -> None:
    """Set the session lock timeout before any DDL, then hand the transaction to Alembic.

    `SET` is session-scoped, so the commit below loses nothing. It is required: a `SET`
    leaves an implicit transaction open, Alembic would read that as a caller-owned
    transaction and skip its own commit, and the migration's DDL would then be rolled
    back when the connection closes.
    """
    connection.exec_driver_sql(LOCK_TIMEOUT_SQL)
    connection.commit()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
