"""Scratch-Postgres helper shared by the Phase 9 identity tests.

This mirrors `tests/store/conftest.py` and the fixture block in `tests/ingest/test_acceptance.py`.
It is a plain module rather than a `tests/identity/conftest.py` because pytest would give that
file the module name `conftest` and shadow `tests/conftest.py`. A test module imports the
`scratch_db` fixture directly (`from _db import scratch_db`), which pytest collects as a fixture
of that module.
"""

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

DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5432/pme"
DSN_VARIABLE = "POSTGRES_DSN"

SCRATCH_NAME = re.compile(r"pme_test_[0-9a-f]{8}")

LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})

ALEMBIC_TIMEOUT_S = 180


@dataclass(frozen=True)
class ScratchDatabase:
    name: str
    dsn: str

    @contextlib.contextmanager
    def connection(self, *, autocommit: bool = True) -> Iterator[psycopg.Connection[Any]]:
        with psycopg.connect(self.dsn, autocommit=autocommit) as conn:
            yield conn

    def alembic(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["uv", "run", "alembic", *args],
            cwd=REPO_ROOT,
            env={**os.environ, DSN_VARIABLE: self.dsn},
            capture_output=True,
            text=True,
            timeout=ALEMBIC_TIMEOUT_S,
            check=False,
        )


def with_database(dsn: str, name: str) -> str:
    parts = urlsplit(dsn)
    return urlunsplit(parts._replace(path=f"/{name}"))


def create_database(base: str, name: str) -> None:
    with psycopg.connect(base, autocommit=True) as conn:
        # pi-lens-ignore: python-sql-injection
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))


def drop_database(base: str, name: str) -> None:
    with psycopg.connect(base, autocommit=True) as conn:
        conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE datname = %s AND pid <> pg_backend_pid()",
            (name,),
        )
        # pi-lens-ignore: python-sql-injection
        conn.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(name)))


def guard(base: str, name: str) -> None:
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
    base = os.environ.get(DSN_VARIABLE) or DEFAULT_DSN
    name = f"pme_test_{secrets.token_hex(4)}"
    guard(base, name)
    database = ScratchDatabase(name=name, dsn=with_database(base, name))
    create_database(base, name)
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
        drop_database(base, name)
        if previous is None:
            os.environ.pop(DSN_VARIABLE, None)
        else:
            os.environ[DSN_VARIABLE] = previous
