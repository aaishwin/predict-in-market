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

DSN_VARIABLE = "POSTGRES_DSN"

LOCK_TIMEOUT_SQL = "SET lock_timeout = '3s'"

_POSTGRES_PREFIX = "postgresql://"
_PSYCOPG_PREFIX = "postgresql+psycopg://"


def include_name(
    name: str | None, type_: str, parent_names: Mapping[str, str | None] | None
) -> bool:
    if type_ != "table":
        return True
    return not is_partition_child(name or "")


def dsn() -> str:
    value = os.environ.get(DSN_VARIABLE)
    if not value:
        raise RuntimeError(
            f"{DSN_VARIABLE} is not set. Alembic reads the connection string from the "
            f"environment and has no default, so an unset {DSN_VARIABLE} fails here "
            f"rather than migrating whichever database a fallback would name."
        )
    return _for_sqlalchemy(value)


def _for_sqlalchemy(value: str) -> str:
    if not value.startswith(_POSTGRES_PREFIX):
        return value
    return _PSYCOPG_PREFIX + value[len(_POSTGRES_PREFIX) :]


def _configure_options() -> dict[str, object]:
    return {
        "target_metadata": target_metadata,
        "compare_type": True,
        "include_name": include_name,
    }


def run_migrations_offline() -> None:
    context.configure(
        url=dsn(),
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        **_configure_options(),  # type: ignore[arg-type]
    )

    with context.begin_transaction():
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
    connection.exec_driver_sql(LOCK_TIMEOUT_SQL)
    connection.commit()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
