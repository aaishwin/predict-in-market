"""Metadata checks for the twelve Phase 4 tables (plan Task 2).

No database: every assertion reads `pme.store.schema.metadata`. The live half — that this
DDL actually creates, that the exclusion constraint rejects an overlap, that a window query
prunes to one child — is Task 6's `tests/store/test_migrations.py`, because it needs the
parents from migrations 0001/0002 and a scratch database.

The drift check the plan names is `test_every_enum_check_matches_its_enum`: `schema.py`
derives its `CHECK` literals from `pme.contracts.enums` (D-P4-08), so a new enum member that
nobody added to a revision shows up here as a metadata change rather than as a value missing
from every database built since.
"""

import re
import typing
from enum import StrEnum

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import DOUBLE_PRECISION, JSON, JSONB, REAL

import pme.store.partitions as partitions
import pme.store.schema as schema
from pme.contracts.book import AgeBasis
from pme.contracts.enums import (
    BookSource,
    BookStatus,
    Comparator,
    GroupRole,
    MarketStatus,
    QtyBasis,
    ReasonCode,
)
from pme.contracts.market import TimeBasis
from pme.contracts.records import TakerSide

metadata = schema.metadata

TWELVE_TABLES = {
    "venue_series",
    "venue_event",
    "market",
    "market_version",
    "outcome",
    "raw_segment",
    "book_head",
    "book_snapshot_index",
    "trade",
    "resolution",
    "idempotency_key",
    "pipeline_check",
}

PARTITIONED_TABLES = ("raw_segment", "book_snapshot_index", "trade", "resolution")

ENUM_COLUMNS = (
    ("market", "group_role", GroupRole),
    ("market", "status", MarketStatus),
    ("market_version", "group_role", GroupRole),
    ("market_version", "comparator", Comparator),
    ("book_head", "status", BookStatus),
    ("book_head", "source", BookSource),
    ("book_head", "reason", ReasonCode),
    ("book_snapshot_index", "status", BookStatus),
    ("book_snapshot_index", "source", BookSource),
    ("trade", "qty_basis", QtyBasis),
)

# `Literal` in the contracts, so their value sets are spelled out in `schema.py` and pinned
# to `typing.get_args` here.
LITERAL_COLUMNS = (
    ("market_version", "time_basis", TimeBasis),
    ("trade", "taker_side", TakerSide),
    ("book_head", "age_basis", AgeBasis),
)


def _check_text(table_name: str, column: str) -> str:
    """The SQL text of `<table>_<column>_check`, which must exist and be a `CHECK`."""
    table = metadata.tables[table_name]
    name = f"{table_name}_{column}_check"
    for constraint in table.constraints:
        if isinstance(constraint, sa.CheckConstraint) and constraint.name == name:
            return str(constraint.sqltext)
    raise AssertionError(f"{table_name} has no CHECK named {name}")


def _check_literals(table_name: str, column: str) -> set[str]:
    """The quoted values a `CHECK ... IN (...)` names. Enum values carry no quote marks."""
    return set(re.findall(r"'([^']*)'", _check_text(table_name, column)))


def _enum_values(enum: type) -> set[str]:
    """The enum's value set. Cast because neither checker models `EnumMeta.__iter__`."""
    return {member.value for member in typing.cast("typing.Iterable[StrEnum]", enum)}


# --- no float, no decimal, no JSON (D-02, D-03) ----------------------------------------


def test_no_column_uses_a_float_or_decimal_type() -> None:
    """A float in a money or quantity path is a wrong number, not a rounding difference."""
    float_types = (sa.Float, sa.Numeric)
    offenders = [
        f"{table.name}.{column.name}: {column.type}"
        for table in metadata.tables.values()
        for column in table.columns
        if isinstance(column.type, float_types)
    ]
    assert offenders == []
    # The aliases a reviewer might reach for are all `Float`/`Numeric` subclasses, so the
    # scan above covers them; this keeps the claim honest if that ever stops being true.
    for alias in (REAL, DOUBLE_PRECISION):
        assert issubclass(alias, sa.Float)


def test_no_column_uses_json() -> None:
    """D-03: raw frames live in the object store; a JSONB column here would be a copy."""
    offenders = [
        f"{table.name}.{column.name}: {column.type}"
        for table in metadata.tables.values()
        for column in table.columns
        if isinstance(column.type, (JSON, JSONB))
    ]
    assert offenders == []


# --- partitioning (D-P4-05) -------------------------------------------------------------


def test_a_unique_key_on_a_partitioned_table_carries_dt() -> None:
    """PostgreSQL rejects a unique key that omits the partition key, and idempotency is per day."""
    missing: list[str] = []
    for name in PARTITIONED_TABLES:
        table = metadata.tables[name]
        for constraint in table.constraints:
            if isinstance(constraint, sa.UniqueConstraint) and "dt" not in constraint.columns:
                missing.append(f"{name}: {constraint.name}")
        for index in table.indexes:
            if index.unique and "dt" not in index.columns:
                missing.append(f"{name}: {index.name}")
    assert missing == []


def test_the_four_parents_are_range_partitioned_on_dt() -> None:
    for name in PARTITIONED_TABLES:
        options = metadata.tables[name].dialect_options["postgresql"]
        assert options["partition_by"] == "RANGE (dt)", name


def test_metadata_declares_no_partition_child() -> None:
    """A child is built by `partition_maintenance`, never by metadata (D-P4-01)."""
    assert [name for name in metadata.tables if schema.is_partition_child(name)] == []


def test_metadata_declares_exactly_the_twelve_tables() -> None:
    assert set(metadata.tables) == TWELVE_TABLES


# --- enum literals (D-P4-08) ------------------------------------------------------------


@pytest.mark.parametrize(("table_name", "column", "enum"), ENUM_COLUMNS)
def test_every_enum_check_matches_its_enum(table_name: str, column: str, enum: type) -> None:
    """Set equality in both directions: a new member must fail here, so must a stray literal."""
    assert _check_literals(table_name, column) == _enum_values(enum)


@pytest.mark.parametrize(("table_name", "column", "alias"), LITERAL_COLUMNS)
def test_every_literal_check_matches_the_contract(
    table_name: str, column: str, alias: object
) -> None:
    assert _check_literals(table_name, column) == set(typing.get_args(alias))


def test_a_nullable_enum_column_still_has_its_check() -> None:
    """`book_head.reason` is nullable, and `NULL IN (...)` is unknown, so NULL passes."""
    assert metadata.tables["book_head"].c.reason.nullable is True
    assert _check_literals("book_head", "reason") == _enum_values(ReasonCode)


# --- indexes ----------------------------------------------------------------------------


def test_every_index_is_declared_and_uniquely_named() -> None:
    seen: list[str] = []
    for table in metadata.tables.values():
        for index in table.indexes:
            assert index.name, f"{table.name} has an unnamed index"
            assert index.table is table, f"{index.name} is not declared on {table.name}"
            for column in index.columns:
                assert column.table is table, f"{index.name} names a column outside {table.name}"
            assert index.name not in seen, f"{index.name} is declared twice"
            seen.append(index.name)


def test_index_names_fit_the_identifier_limit() -> None:
    """PostgreSQL truncates at 63 bytes silently, so a longer name stops matching metadata."""
    long_names = [
        index.name
        for table in metadata.tables.values()
        for index in table.indexes
        if index.name is not None and len(index.name) > 63
    ]
    assert long_names == []


def test_book_head_index_is_partial_on_not_live() -> None:
    """Anchor line 256: delivery reads the unhealthy heads."""
    (index,) = metadata.tables["book_head"].indexes
    predicate = index.dialect_options["postgresql"]["where"]
    assert predicate is not None
    assert "LIVE" in str(predicate)
    assert "status" in str(predicate)


def test_trade_has_a_btree_desc_index_and_a_brin() -> None:
    """Anchor line 253: per-market recent prints, plus a time-window scan."""
    table = metadata.tables["trade"]
    by_name = {str(index.name): index for index in table.indexes}
    # SQLAlchemy ships no annotations for the dialect constructor, so the ignore states the
    # gap rather than papering over it with a cast that would silence real errors too.
    dialect = postgresql.dialect()  # type: ignore[no-untyped-call]

    btree = by_name["ix_trade_venue_market_id_ts_recv_ms"]
    assert str(sa.schema.CreateIndex(btree).compile(dialect=dialect)) == (
        "CREATE INDEX ix_trade_venue_market_id_ts_recv_ms"
        " ON trade (venue, market_id, ts_recv_ms DESC)"
    )

    brin = by_name["ix_trade_ts_recv_ms_brin"]
    assert brin.dialect_options["postgresql"]["using"] == "brin"
    assert "USING brin (ts_recv_ms)" in str(sa.schema.CreateIndex(brin).compile(dialect=dialect))


def test_outcome_token_id_is_unique_only_where_present() -> None:
    """A plain UNIQUE is inert for the Polymarket rows that carry no token id."""
    table = metadata.tables["outcome"]
    (index,) = [candidate for candidate in table.indexes if candidate.unique]
    assert [column.name for column in index.columns] == ["token_id"]
    assert "IS NOT NULL" in str(index.dialect_options["postgresql"]["where"])


# --- market_version: SCD2 identity and non-overlap --------------------------------------


def test_market_version_key_is_generated_always() -> None:
    """D-P4-06: an addressable row identity, and the one one-way door in Phase 4."""
    column = metadata.tables["market_version"].c.version_id
    assert column.primary_key is True
    assert isinstance(column.server_default, sa.Identity)
    assert column.server_default.always is True


def test_market_version_exclusion_constraint_is_registered() -> None:
    """The exclusion is DDL, not a `Constraint` object, so it is registered as one."""
    table = metadata.tables["market_version"]
    assert typing.cast("typing.Any", sa).event.contains(
        table, "after_create", schema.MARKET_VERSION_NO_OVERLAP
    )
    statement = str(schema.MARKET_VERSION_NO_OVERLAP)
    assert "market_version_no_overlap" in statement
    assert "EXCLUDE USING gist" in statement
    assert "market_id WITH =" in statement
    assert "valid WITH &&" in statement


def test_market_version_valid_range_is_half_open() -> None:
    """`&&` assumes `[)`, so the range's inclusivity is enforced rather than assumed."""
    text = _check_text("market_version", "valid_half_open")
    assert "lower_inc(valid)" in text
    assert "NOT upper_inc(valid)" in text


def test_market_version_is_not_partitioned() -> None:
    """Plan remaining item 5: an exclusion needs equality on every partition-key column."""
    assert metadata.tables["market_version"].dialect_options["postgresql"]["partition_by"] is None


# --- the fence re-export ----------------------------------------------------------------


def test_is_partition_child_is_the_partitions_function() -> None:
    """`alembic/env.py` imports it from here; two definitions would fence two name sets."""
    assert schema.is_partition_child is partitions.is_partition_child


# --- the book digest format check (audit finding 6) --------------------------------------
# `raw_segment.sha256` has carried `~ '^[0-9a-f]{64}$'` since 0002. The index's digest is the
# only proof that the object at `object_key` is the book the row describes, so a malformed
# one has to be refused the same way -- and by a name a revision can restate exactly, or
# `alembic check` reports drift forever.


def _check(table_name: str, name: str) -> sa.CheckConstraint:
    """The named `CHECK` on a metadata table, or a failure naming what is there instead."""
    table = metadata.tables[table_name]
    for constraint in table.constraints:
        if isinstance(constraint, sa.CheckConstraint) and constraint.name == name:
            return constraint
    found = sorted(
        str(constraint.name) for constraint in table.constraints if constraint.name is not None
    )
    raise AssertionError(f"{table_name} has no CHECK named {name}; it has {found}")


def test_the_book_digest_check_exists_with_the_name_the_revision_uses() -> None:
    """`book_snapshot_index_sha256_check` is the exact name 0003 creates.

    Read through the naming convention: `ck_%(table_name)s_%(column_0_N_name)s` is the
    template a nameless `CHECK` would take, and this one must not take it -- 0003 writes the
    name by hand, so a mismatch here is a constraint 0003 creates and the metadata does not
    describe.
    """
    constraint = _check("book_snapshot_index", "book_snapshot_index_sha256_check")

    assert str(constraint.sqltext) == "sha256 ~ '^[0-9a-f]{64}$'"


def test_the_book_digest_check_matches_the_raw_segment_one() -> None:
    """One digest, one rule: the two checks must not drift apart."""
    raw = _check("raw_segment", "raw_segment_sha256_check")
    book = _check("book_snapshot_index", "book_snapshot_index_sha256_check")

    assert str(book.sqltext) == str(raw.sqltext)


def test_the_book_digest_column_stays_nullable() -> None:
    """`NULL ~ ...` is unknown, not false, so a delta row with no object of its own passes.

    Making the column `NOT NULL` to "help" the check would refuse every delta row.
    """
    table = metadata.tables["book_snapshot_index"]

    assert table.c.sha256.nullable is True


# --- the age basis default is the venue clock (audit finding 2, schema half) -------------


def test_book_head_age_basis_defaults_to_venue_in_the_schema() -> None:
    """A writer that omits the column stores `VENUE`, not the transport age `RECEIVE`.

    D-07: receive time is not an age. The contract default and this column default have to
    agree, or the row a batch writes describes a book the contract would have refused.
    """
    table = metadata.tables["book_head"]
    column = table.c.age_basis

    assert isinstance(column.server_default, sa.DefaultClause), (
        f"book_head.age_basis has no server default: {column.server_default!r}"
    )
    assert str(column.server_default.arg) == "'VENUE'"
    assert column.nullable is False


def test_the_age_basis_check_still_allows_both_bases() -> None:
    """The default moved; the vocabulary did not, so an explicit `RECEIVE` row still stores."""
    literals = _check_literals("book_head", "age_basis")

    assert literals == {"VENUE", "RECEIVE"}
