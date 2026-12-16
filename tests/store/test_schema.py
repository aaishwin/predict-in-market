import ast
import re
import typing
from enum import StrEnum
from pathlib import Path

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
    GroupSemantics,
    MarketStatus,
    PipelineMode,
    QtyBasis,
    ReasonCode,
)
from pme.contracts.market import TimeBasis
from pme.contracts.normalize import DeadLetterReason
from pme.contracts.records import TakerSide

metadata = schema.metadata

FOURTEEN_TABLES = {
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
    "ingest_checkpoint",
    "dead_letter",
}

PARTITIONED_TABLES = ("raw_segment", "book_snapshot_index", "trade", "resolution")

ENUM_COLUMNS = (
    ("market", "group_role", GroupRole),
    ("market", "group_semantics", GroupSemantics),
    ("market", "status", MarketStatus),
    ("market_version", "group_role", GroupRole),
    ("market_version", "comparator", Comparator),
    ("book_head", "status", BookStatus),
    ("book_head", "source", BookSource),
    ("book_head", "reason", ReasonCode),
    ("book_snapshot_index", "status", BookStatus),
    ("book_snapshot_index", "source", BookSource),
    ("trade", "qty_basis", QtyBasis),
    ("pipeline_check", "mode", PipelineMode),
    ("dead_letter", "reason", DeadLetterReason),
)

LITERAL_COLUMNS = (
    ("market_version", "time_basis", TimeBasis),
    ("trade", "taker_side", TakerSide),
    ("book_head", "age_basis", AgeBasis),
)


def check_text(table_name: str, column: str) -> str:
    table = metadata.tables[table_name]
    name = f"{table_name}_{column}_check"
    for constraint in table.constraints:
        if isinstance(constraint, sa.CheckConstraint) and constraint.name == name:
            return str(constraint.sqltext)
    raise AssertionError(f"{table_name} has no CHECK named {name}")


def check_literals(table_name: str, column: str) -> set[str]:
    return set(re.findall(r"'([^']*)'", check_text(table_name, column)))


def enum_values(enum: type) -> set[str]:
    members = typing.cast("typing.Iterable[StrEnum]", enum)
    return {member.value for member in members}


def test_no_column_uses_a_float_or_decimal_type() -> None:
    float_types = (sa.Float, sa.Numeric)
    offenders = [
        f"{table.name}.{column.name}: {column.type}"
        for table in metadata.tables.values()
        for column in table.columns
        if isinstance(column.type, float_types)
    ]
    assert offenders == []
    for alias in (REAL, DOUBLE_PRECISION):
        assert issubclass(alias, sa.Float)


def test_no_column_uses_json() -> None:
    offenders = [
        f"{table.name}.{column.name}: {column.type}"
        for table in metadata.tables.values()
        for column in table.columns
        if isinstance(column.type, (JSON, JSONB))
    ]
    assert offenders == []


def test_a_unique_key_on_a_partitioned_table_carries_dt() -> None:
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
    assert [name for name in metadata.tables if schema.is_partition_child(name)] == []


def test_metadata_declares_exactly_the_fourteen_tables() -> None:
    assert set(metadata.tables) == FOURTEEN_TABLES


@pytest.mark.parametrize(("table_name", "column", "enum"), ENUM_COLUMNS)
def test_every_enum_check_matches_its_enum(table_name: str, column: str, enum: type) -> None:
    assert check_literals(table_name, column) == enum_values(enum)


@pytest.mark.parametrize(("table_name", "column", "alias"), LITERAL_COLUMNS)
def test_every_literal_check_matches_the_contract(
    table_name: str, column: str, alias: object
) -> None:
    assert check_literals(table_name, column) == set(typing.get_args(alias))


def test_a_nullable_enum_column_still_has_its_check() -> None:
    assert metadata.tables["book_head"].c.reason.nullable is True
    assert check_literals("book_head", "reason") == enum_values(ReasonCode)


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
    long_names = [
        index.name
        for table in metadata.tables.values()
        for index in table.indexes
        if index.name is not None and len(index.name) > 63
    ]
    assert long_names == []


def test_book_head_index_is_partial_on_not_live() -> None:
    (index,) = metadata.tables["book_head"].indexes
    predicate = index.dialect_options["postgresql"]["where"]
    assert predicate is not None
    assert "LIVE" in str(predicate)
    assert "status" in str(predicate)


def test_trade_has_a_btree_desc_index_and_a_brin() -> None:
    table = metadata.tables["trade"]
    by_name = {str(index.name): index for index in table.indexes}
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
    table = metadata.tables["outcome"]
    (index,) = [candidate for candidate in table.indexes if candidate.unique]
    assert [column.name for column in index.columns] == ["token_id"]
    assert "IS NOT NULL" in str(index.dialect_options["postgresql"]["where"])


def test_market_version_key_is_generated_always() -> None:
    column = metadata.tables["market_version"].c.version_id
    assert column.primary_key is True
    assert isinstance(column.server_default, sa.Identity)
    assert column.server_default.always is True


def test_market_version_exclusion_constraint_is_registered() -> None:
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
    text = check_text("market_version", "valid_half_open")
    assert "lower_inc(valid)" in text
    assert "NOT upper_inc(valid)" in text


def test_market_version_is_not_partitioned() -> None:
    assert metadata.tables["market_version"].dialect_options["postgresql"]["partition_by"] is None


def test_is_partition_child_is_the_partitions_function() -> None:
    assert schema.is_partition_child is partitions.is_partition_child


def test_pipeline_check_keys_on_observed_at_ms_with_a_recent_index() -> None:
    table = metadata.tables["pipeline_check"]
    uniques = [
        constraint
        for constraint in table.constraints
        if isinstance(constraint, sa.UniqueConstraint)
    ]
    assert [str(constraint.name) for constraint in uniques] == [
        "uq_pipeline_check_check_name_partition_key_observed_at_ms"
    ]
    assert [column.name for column in uniques[0].columns] == [
        "check_name",
        "partition_key",
        "observed_at_ms",
    ]
    (index,) = table.indexes
    dialect = postgresql.dialect()  # type: ignore[no-untyped-call]
    assert str(sa.schema.CreateIndex(index).compile(dialect=dialect)) == (
        "CREATE INDEX ix_pipeline_check_check_name_observed_at_ms"
        " ON pipeline_check (check_name, observed_at_ms DESC)"
    )


def test_pipeline_check_requires_observed_at_ms_and_defaults_mode_to_live() -> None:
    table = metadata.tables["pipeline_check"]

    observed_at_ms = table.c.observed_at_ms
    assert isinstance(observed_at_ms.type, sa.BigInteger)
    assert observed_at_ms.nullable is False

    mode = table.c.mode
    assert isinstance(mode.type, sa.Text)
    assert mode.nullable is False
    assert isinstance(mode.server_default, sa.DefaultClause)
    assert str(mode.server_default.arg) == "'LIVE'"


def test_ingest_checkpoint_keys_on_venue_endpoint_and_query() -> None:
    table = metadata.tables["ingest_checkpoint"]
    assert [column.name for column in table.columns] == [
        "venue",
        "endpoint",
        "canonical_query",
        "cursor",
        "last_fingerprint",
        "pages",
        "updated_at_ms",
        "completed_at_ms",
    ]
    primary_key = table.primary_key
    assert str(primary_key.name) == "pk_ingest_checkpoint"
    assert [column.name for column in primary_key.columns] == [
        "venue",
        "endpoint",
        "canonical_query",
    ]
    assert table.c.cursor.nullable is True
    assert table.c.last_fingerprint.nullable is True
    assert table.c.completed_at_ms.nullable is True
    assert table.c.updated_at_ms.nullable is False
    assert table.c.pages.nullable is False
    assert isinstance(table.c.pages.server_default, sa.DefaultClause)
    assert str(table.c.pages.server_default.arg) == "0"
    assert table.indexes == set()
    for column in ("pages", "updated_at_ms", "completed_at_ms"):
        constraint = check("ingest_checkpoint", f"ingest_checkpoint_{column}_check")
        assert str(constraint.sqltext) == f"{column} >= 0"


def check(table_name: str, name: str) -> sa.CheckConstraint:
    table = metadata.tables[table_name]
    for constraint in table.constraints:
        if isinstance(constraint, sa.CheckConstraint) and constraint.name == name:
            return constraint
    found = sorted(
        str(constraint.name) for constraint in table.constraints if constraint.name is not None
    )
    raise AssertionError(f"{table_name} has no CHECK named {name}; it has {found}")


def test_the_book_digest_check_exists_with_the_name_the_revision_uses() -> None:
    constraint = check("book_snapshot_index", "book_snapshot_index_sha256_check")

    assert str(constraint.sqltext) == "sha256 ~ '^[0-9a-f]{64}$'"


def test_the_book_digest_check_matches_the_raw_segment_one() -> None:
    raw = check("raw_segment", "raw_segment_sha256_check")
    book = check("book_snapshot_index", "book_snapshot_index_sha256_check")

    assert str(book.sqltext) == str(raw.sqltext)


def test_the_book_digest_column_stays_nullable() -> None:
    table = metadata.tables["book_snapshot_index"]

    assert table.c.sha256.nullable is True


def test_book_head_age_basis_defaults_to_venue_in_the_schema() -> None:
    table = metadata.tables["book_head"]
    column = table.c.age_basis

    assert isinstance(column.server_default, sa.DefaultClause), (
        f"book_head.age_basis has no server default: {column.server_default!r}"
    )
    assert str(column.server_default.arg) == "'VENUE'"
    assert column.nullable is False


def test_the_age_basis_check_still_allows_both_bases() -> None:
    literals = check_literals("book_head", "age_basis")

    assert literals == {"VENUE", "RECEIVE"}


def test_venue_event_identity_columns_are_nullable_and_defaultless() -> None:
    table = metadata.tables["venue_event"]

    for name in ("enable_neg_risk", "neg_risk_augmented", "mutually_exclusive"):
        column = table.c[name]
        assert isinstance(column.type, sa.Boolean), name
        assert column.nullable is True, name
        assert column.server_default is None, name

    collateral = table.c.collateral_return_type
    assert isinstance(collateral.type, sa.Text)
    assert collateral.nullable is True
    assert collateral.server_default is None


def test_market_identity_columns_are_nullable_text() -> None:
    table = metadata.tables["market"]

    for name in ("venue_event_id", "question_id", "neg_risk_market_id", "neg_risk_request_id"):
        column = table.c[name]
        assert isinstance(column.type, sa.Text), name
        assert column.nullable is True, name
        assert column.server_default is None, name


def test_market_group_columns_are_not_null_with_their_defaults() -> None:
    table = metadata.tables["market"]

    cardinality = table.c.group_cardinality
    assert isinstance(cardinality.type, sa.Integer)
    assert cardinality.nullable is False
    assert isinstance(cardinality.server_default, sa.DefaultClause)
    assert str(cardinality.server_default.arg) == "1"

    semantics = table.c.group_semantics
    assert isinstance(semantics.type, sa.Text)
    assert semantics.nullable is False
    assert isinstance(semantics.server_default, sa.DefaultClause)
    assert str(semantics.server_default.arg) == "'independent'"


def test_market_pins_group_role_to_its_cardinality() -> None:
    constraint = check("market", "market_group_role_cardinality_check")

    assert str(constraint.sqltext) == (
        "(group_role = 'WHOLE' AND group_cardinality = 1) "
        "OR (group_role = 'MEMBER' AND group_cardinality >= 2)"
    )


def test_market_version_clause_hash_is_not_null_and_pinned_to_the_versioned_shape() -> None:
    column = metadata.tables["market_version"].c.clause_hash

    assert isinstance(column.type, sa.Text)
    assert column.nullable is False
    assert column.server_default is None
    assert str(check("market_version", "market_version_clause_hash_check").sqltext) == (
        "clause_hash ~ '^v[0-9]+:[0-9a-f]{64}$'"
    )


CAP_THRESHOLD_CHECK = (
    "(comparator = 'BETWEEN' AND threshold_micros IS NOT NULL "
    "AND cap_threshold_micros IS NOT NULL AND threshold_micros < cap_threshold_micros) "
    "OR (comparator <> 'BETWEEN' AND cap_threshold_micros IS NULL)"
)


def test_market_version_cap_threshold_column_is_a_nullable_big_integer() -> None:
    column = metadata.tables["market_version"].c.cap_threshold_micros

    assert isinstance(column.type, sa.BigInteger)
    assert column.nullable is True
    assert column.server_default is None
    assert metadata.tables["market_version"].c.threshold_micros.nullable is True


def test_market_version_cap_threshold_check_pins_the_bucket_shape() -> None:
    constraint = check("market_version", "market_version_cap_threshold_micros_check")

    assert str(constraint.sqltext) == CAP_THRESHOLD_CHECK
    assert check_literals("market_version", "cap_threshold_micros") == {"BETWEEN"}


def test_the_comparator_check_carries_every_comparator_including_between() -> None:
    assert check_literals("market_version", "comparator") == enum_values(Comparator)
    assert "BETWEEN" in check_text("market_version", "comparator")


def add_constraint_checks(source: str) -> set[tuple[str, str]]:
    """Every `ADD CONSTRAINT name CHECK (body)` in the module's string constants."""
    found: set[tuple[str, str]] = set()
    for node in ast.walk(ast.parse(source)):
        if not (isinstance(node, ast.Constant) and isinstance(node.value, str)):
            continue
        pattern = r"ALTER TABLE market_version ADD CONSTRAINT (\S+) CHECK \((.*)\)"
        match = re.fullmatch(pattern, node.value)
        if match is not None:
            found.add((match.group(1), match.group(2)))
    return found


def test_the_cap_check_the_metadata_declares_is_the_one_the_migration_adds() -> None:
    migration = Path(__file__).resolve().parents[2] / "alembic" / "versions"
    source = (migration / "0006_silver_normalization.py").read_text(encoding="utf-8")
    declared = {
        str(constraint.name): str(constraint.sqltext)
        for constraint in metadata.tables["market_version"].constraints
        if isinstance(constraint, sa.CheckConstraint)
        and str(constraint.name)
        in {"market_version_cap_threshold_micros_check", "market_version_comparator_check"}
    }
    assert declared == {
        "market_version_cap_threshold_micros_check": CAP_THRESHOLD_CHECK,
        "market_version_comparator_check": "comparator IN "
        "('EQ', 'GE', 'GT', 'LE', 'LT', 'BETWEEN')",
    }
    every_added = add_constraint_checks(source)
    added = {(name, body) for name, body in every_added if name in declared}
    assert set(declared.items()) <= added
    restored = ("market_version_comparator_check", "comparator IN ('EQ', 'GE', 'GT', 'LE', 'LT')")
    assert restored in every_added, "the downgrade must restore the five-literal comparator check"


def test_dead_letter_keys_on_venue_and_payload_sha256() -> None:
    table = metadata.tables["dead_letter"]

    primary_key = table.primary_key
    assert str(primary_key.name) == "pk_dead_letter"
    assert [column.name for column in primary_key.columns] == ["venue", "payload_sha256"]
    assert primary_key.columns["venue"].nullable is False
    assert primary_key.columns["payload_sha256"].nullable is False
    assert table.dialect_options["postgresql"]["partition_by"] is None
    assert table.indexes == set()


def test_dead_letter_columns_have_the_declared_types_and_nullability() -> None:
    table = metadata.tables["dead_letter"]

    assert set(table.c.keys()) == {
        "venue",
        "payload_sha256",
        "reason",
        "detail",
        "object_key",
        "venue_market_id",
        "bronze_object_key",
        "ts_recv_ms",
        "replayed_at",
        "created_at",
        "updated_at",
    }
    for name in ("venue", "payload_sha256", "reason", "detail", "object_key"):
        assert isinstance(table.c[name].type, sa.Text), name
        assert table.c[name].nullable is False, name
        assert table.c[name].server_default is None, name
    for name in ("venue_market_id", "bronze_object_key"):
        assert isinstance(table.c[name].type, sa.Text), name
        assert table.c[name].nullable is True, name
        assert table.c[name].server_default is None, name

    assert isinstance(table.c.ts_recv_ms.type, sa.BigInteger)
    assert table.c.ts_recv_ms.nullable is False

    replayed_at = table.c.replayed_at
    assert isinstance(replayed_at.type, sa.DateTime)
    assert replayed_at.type.timezone is True
    assert replayed_at.nullable is True
    assert replayed_at.server_default is None

    for name in ("created_at", "updated_at"):
        column = table.c[name]
        assert isinstance(column.type, sa.DateTime), name
        assert column.type.timezone is True, name
        assert column.nullable is False, name
        assert isinstance(column.server_default, sa.DefaultClause), name
        assert str(column.server_default.arg) == "now()", name


def test_dead_letter_checks_the_sha256_the_reason_and_the_receive_time() -> None:
    assert str(check("dead_letter", "dead_letter_payload_sha256_check").sqltext) == (
        "payload_sha256 ~ '^[0-9a-f]{64}$'"
    )
    assert check_literals("dead_letter", "reason") == enum_values(DeadLetterReason)
    assert str(check("dead_letter", "dead_letter_ts_recv_ms_check").sqltext) == "ts_recv_ms >= 0"


def test_the_dead_letter_sha_check_matches_the_raw_segment_one() -> None:
    dead = check("dead_letter", "dead_letter_payload_sha256_check")
    raw = check("raw_segment", "raw_segment_sha256_check")

    assert str(dead.sqltext).split("~", 1)[1] == str(raw.sqltext).split("~", 1)[1]
