"""A session-scoped scratch database for the Phase 4 acceptance suite (plan Task 6).

One database per run, built from `alembic upgrade head` and nothing else, dropped at the
end. Every test that needs the schema asks for `scratch_db`; the metadata-only tests do
not, so they keep running with no server at all.

`alembic` runs as a **subprocess** rather than through `alembic.command`: the CLI is the
path CI and the deploy use, it reads `POSTGRES_DSN` through `alembic/env.py` exactly as in
production, and its exit code is the fact the acceptance cases assert on.

**This fixture drops a database.** It therefore refuses — raises, never skips — unless the
base DSN's host is loopback and the name it is about to create matches
`^pme_test_[0-9a-f]{8}$`. The guard runs before the first `CREATE DATABASE`: a DSN pointed
at a real host would otherwise create and drop a database there.
"""

from __future__ import annotations

import contextlib
import os
import re
import secrets
import subprocess
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import psycopg
import pytest
from psycopg import sql

REPO_ROOT = Path(__file__).resolve().parents[2]

# The same default `pme.platform.settings` carries, so an unset variable still tests
# something rather than erroring out on a machine where the dev database is the default.
DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5432/pme"
DSN_VARIABLE = "POSTGRES_DSN"

# The name rule the guard enforces. `secrets.token_hex(4)` always satisfies it; the guard
# is what makes a future edit to the naming (`pme_test_{DATE}`, `pme_test_{base}`) fail
# loudly instead of dropping something that is not a scratch database.
SCRATCH_NAME = re.compile(r"pme_test_[0-9a-f]{8}")

# `::1` is the v6 loopback; `urlsplit` reports it without brackets.
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})

ALEMBIC_TIMEOUT_S = 180


@dataclass(frozen=True)
class ScratchDatabase:
    """The scratch database: its name, its DSN, and the two helpers a test needs."""

    name: str
    dsn: str

    @contextlib.contextmanager
    def connection(self, *, autocommit: bool = True) -> Iterator[psycopg.Connection[Any]]:
        """A connection closed on exit, so none outlives the test that opened it.

        `autocommit=True` because most statements here are one-off DDL or a constraint
        probe, and `partition_maintenance` opens its own transaction. A test that holds a
        lock passes `autocommit=False` and rolls back explicitly.
        """
        with psycopg.connect(self.dsn, autocommit=autocommit) as conn:
            yield conn

    def alembic(self, *args: str) -> subprocess.CompletedProcess[str]:
        """`uv run alembic <args>` against the scratch database, DSN in the child env."""
        return subprocess.run(
            ["uv", "run", "alembic", *args],
            cwd=REPO_ROOT,
            env={**os.environ, DSN_VARIABLE: self.dsn},
            capture_output=True,
            text=True,
            timeout=ALEMBIC_TIMEOUT_S,
            check=False,
        )


def _with_database(dsn: str, name: str) -> str:
    parts = urlsplit(dsn)
    return urlunsplit(parts._replace(path=f"/{name}"))


def _admin_connection(dsn: str) -> psycopg.Connection[Any]:
    """A connection to the *base* database: `CREATE`/`DROP DATABASE` need another target."""
    return psycopg.connect(dsn, autocommit=True)


def _create_database(base: str, name: str) -> None:
    # `CREATE DATABASE` cannot run inside a transaction block, hence the autocommit handle.
    with _admin_connection(base) as conn:
        # The identifier is the guarded scratch name, quoted by `Identifier`; no literal here.
        # pi-lens-ignore: python-sql-injection
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))


def _drop_database(base: str, name: str) -> None:
    """Terminate every other backend on the scratch database first, then drop it.

    `DROP DATABASE` refuses while any session is connected, so a test that leaked one
    would otherwise leave the database behind — the failure mode that turns "dropped at
    teardown" into a growing pile of `pme_test_*` databases.
    """
    with _admin_connection(base) as conn:
        conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE datname = %s AND pid <> pg_backend_pid()",
            (name,),
        )
        # The identifier is the guarded scratch name, quoted by `Identifier`; no literal here.
        # pi-lens-ignore: python-sql-injection
        conn.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(name)))


def _guard(base: str, name: str) -> None:
    """Refuse a base DSN or a name this fixture must not create and drop."""
    host = urlsplit(base).hostname
    if host not in LOOPBACK_HOSTS:
        raise RuntimeError(
            f"refusing to create {name!r} on host {host!r}: this fixture drops the database "
            f"it created, so {DSN_VARIABLE} must name a loopback host "
            f"({', '.join(sorted(LOOPBACK_HOSTS))})"
        )
    if SCRATCH_NAME.fullmatch(name) is None:
        raise RuntimeError(
            f"refusing to create {name!r}: the name must match {SCRATCH_NAME.pattern}, "
            f"because this fixture drops it"
        )


@pytest.fixture(scope="session")
def scratch_db() -> Iterator[ScratchDatabase]:
    """`pme_test_<8 hex>` built by `alembic upgrade head`, dropped when the session ends."""
    base = os.environ.get(DSN_VARIABLE) or DEFAULT_DSN
    name = f"pme_test_{secrets.token_hex(4)}"
    _guard(base, name)

    database = ScratchDatabase(name=name, dsn=_with_database(base, name))
    _create_database(base, name)
    previous = os.environ.get(DSN_VARIABLE)
    os.environ[DSN_VARIABLE] = database.dsn
    try:
        upgrade = database.alembic("upgrade", "head")
        if upgrade.returncode != 0:
            raise RuntimeError(
                f"alembic upgrade head failed on {name} (exit {upgrade.returncode}):\n"
                f"{upgrade.stdout}\n{upgrade.stderr}"
            )
        yield database
    finally:
        _drop_database(base, name)
        if previous is None:
            os.environ.pop(DSN_VARIABLE, None)
        else:
            os.environ[DSN_VARIABLE] = previous
