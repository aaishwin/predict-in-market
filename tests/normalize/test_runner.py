"""Phase 10 runner tests: bronze segments to market versions and dead letters."""

import copy
import hashlib
import io
import json
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Final, LiteralString

import polars as pl
import psycopg
import pytest
from psycopg.rows import dict_row

from identity._db import ScratchDatabase, scratch_db  # noqa: F401
from pme.bronze.object_store import ObjectStoreError
from pme.bronze.segment import BRONZE_SCHEMA
from pme.contracts import DeadLetterReason
from pme.normalize import runner
from pme.normalize.runner import with_retry
from pme.platform.metrics import contract_validation_failures_total, dlq_depth
from pme.platform.retry import RetryPolicy
from pme.platform.settings import Settings
from pme.store.dead_letter import depth as dead_letter_depth
from pme.store.partitions import partition_maintenance
from pme.store.raw_segment import insert_segment

FIXTURES = Path(__file__).parent / "fixtures"
TS_RECV_MS = 1_766_000_000_000
FAST_RETRY = RetryPolicy(max_attempts=1)
CLEAN_SQL: Final[LiteralString] = (
    "TRUNCATE dead_letter, market_version, market, raw_segment CASCADE"
)


class FakeStore:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put(self, key: str, path: Path) -> None:
        self.objects[key] = path.read_bytes()

    def head(self, key: str) -> int | None:
        data = self.objects.get(key)
        return None if data is None else len(data)

    def get(self, key: str) -> bytes:
        try:
            return self.objects[key]
        except KeyError as exc:
            raise ObjectStoreError(f"get {key}: missing") from exc


class PutFailingStore(FakeStore):
    def __init__(self) -> None:
        super().__init__()
        self.put_calls = 0

    def put(self, key: str, path: Path) -> None:
        self.put_calls += 1
        raise ObjectStoreError(f"put {key}: refused")


class GetFailingStore(FakeStore):
    def __init__(self) -> None:
        super().__init__()
        self.get_calls = 0

    def get(self, key: str) -> bytes:
        self.get_calls += 1
        raise ObjectStoreError(f"get {key}: refused")


@pytest.fixture
def conn(request: pytest.FixtureRequest) -> Iterator[psycopg.Connection[Any]]:
    database: ScratchDatabase = request.getfixturevalue("scratch_db")
    with psycopg.connect(database.dsn, autocommit=True) as connection:
        partition_maintenance(connection, now=date.today())
        # pi-lens-ignore: python-sql-injection
        connection.execute(CLEAN_SQL)
        try:
            yield connection
        finally:
            # pi-lens-ignore: python-sql-injection
            connection.execute(CLEAN_SQL)


@pytest.fixture
def store() -> FakeStore:
    return FakeStore()


@pytest.fixture
def settings() -> Settings:
    return Settings()  # type: ignore[call-arg]


def bronze_bytes(rows: list[tuple[int, bytes]]) -> bytes:
    frame = pl.DataFrame(
        {
            "market_id": ["kalshi:/markets" for _ in rows],
            "ts_recv_ms": [ts for ts, _ in rows],
            "ts_exchange_ms": [None for _ in rows],
            "conn_epoch": [0 for _ in rows],
            "seq": [None for _ in rows],
            "clock_value": ["" for _ in rows],
            "payload": [payload for _, payload in rows],
        },
        schema=BRONZE_SCHEMA,
    )
    buffer = io.BytesIO()
    frame.write_parquet(buffer)
    return buffer.getvalue()


def add_segment(
    conn: psycopg.Connection[Any],
    store: FakeStore,
    *,
    venue: str,
    rows: list[tuple[int, bytes]],
    object_key: str,
) -> None:
    raw = bronze_bytes(rows)
    store.objects[object_key] = raw
    digest = hashlib.sha256(raw).hexdigest()
    timestamps = [ts for ts, _ in rows]
    inserted = insert_segment(
        conn,
        venue=venue,
        channel="rest_markets",
        sha256=digest,
        object_key=object_key,
        byte_size=len(raw),
        row_count=len(rows),
        dt=date.today(),
        first_ts_ms=min(timestamps),
        last_ts_ms=max(timestamps),
    )
    assert inserted is True


def add_market_row(conn: psycopg.Connection[Any], *, venue: str, venue_market_id: str) -> str:
    market_id = f"{venue}:{venue_market_id}"
    conn.execute(
        "INSERT INTO market (market_id, venue, venue_market_id, market_type, group_role, "
        "group_cardinality, group_semantics, status) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
        (market_id, venue, venue_market_id, "binary", "WHOLE", 1, "independent", "ACTIVE"),
    )
    return market_id


def dict_rows(
    conn: psycopg.Connection[Any],
    statement: LiteralString,
    params: dict[str, object] | None = None,
) -> list[dict[str, Any]]:
    # pi-lens-ignore: python-sql-injection
    cursor = conn.cursor(row_factory=dict_row).execute(statement, params or {})
    return [dict(row) for row in cursor.fetchall()]


def dead_letters(conn: psycopg.Connection[Any]) -> list[dict[str, Any]]:
    return dict_rows(conn, "SELECT * FROM dead_letter ORDER BY venue, payload_sha256")


def versions(conn: psycopg.Connection[Any]) -> list[dict[str, Any]]:
    return dict_rows(
        conn,
        "SELECT version_id, market_id, claim_hash, clause_hash, "
        "lower(valid) AS lower_bound, upper(valid) AS upper_bound, upper_inf(valid) AS is_open "
        "FROM market_version ORDER BY version_id",
    )


def version_count(conn: psycopg.Connection[Any]) -> int:
    row = conn.execute("SELECT count(*) FROM market_version").fetchone()
    assert row is not None
    return int(row[0])


def canonical_bytes(record: dict[str, Any]) -> bytes:
    text = json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return text.encode("utf-8")


def epoch_ms(ms: int) -> datetime:
    return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=ms)


def counter_value(venue: str, reason: DeadLetterReason) -> float:
    return float(
        contract_validation_failures_total.labels(
            venue=venue, reason_code=reason.value
        )._value.get()
    )


def gauge_value(venue: str) -> float:
    return float(dlq_depth.labels(venue=venue)._value.get())


@pytest.mark.integration
@pytest.mark.postgres
def test_page_not_decodable_writes_one_dlq_row_and_its_raw_bytes(
    conn: psycopg.Connection[Any], store: FakeStore, settings: Settings
) -> None:
    page_bytes = (FIXTURES / "page_not_decodable.json").read_bytes()
    add_segment(
        conn,
        store,
        venue="kalshi",
        rows=[(TS_RECV_MS, page_bytes)],
        object_key="bronze/kalshi/page.parquet",
    )
    runner.run(conn, store, settings=settings, retry=FAST_RETRY)

    rows = dead_letters(conn)
    assert len(rows) == 1
    row = rows[0]
    digest = hashlib.sha256(page_bytes).hexdigest()
    expected_key = f"dlq/venue=kalshi/sha256={digest}.json"
    assert row["venue"] == "kalshi"
    assert row["reason"] == DeadLetterReason.PAGE_NOT_DECODABLE.value
    assert row["venue_market_id"] is None
    assert row["payload_sha256"] == digest
    assert row["object_key"] == expected_key
    assert row["bronze_object_key"] == "bronze/kalshi/page.parquet"
    assert row["ts_recv_ms"] == TS_RECV_MS
    assert store.objects[expected_key] == page_bytes
    assert hashlib.sha256(store.objects[expected_key]).hexdigest() == row["payload_sha256"]
    assert version_count(conn) == 0


@pytest.mark.integration
@pytest.mark.postgres
def test_record_refusal_writes_canonical_json_object_and_no_version(
    conn: psycopg.Connection[Any], store: FakeStore, settings: Settings
) -> None:
    fixture_bytes = (FIXTURES / "kalshi_poison.json").read_bytes()
    record: dict[str, Any] = json.loads(fixture_bytes)["markets"][0]
    canonical = canonical_bytes(record)
    digest = hashlib.sha256(canonical).hexdigest()
    assert canonical != fixture_bytes
    add_segment(
        conn,
        store,
        venue="kalshi",
        rows=[(TS_RECV_MS, fixture_bytes)],
        object_key="bronze/kalshi/record-refusal.parquet",
    )
    runner.run(conn, store, settings=settings, retry=FAST_RETRY)

    rows = dead_letters(conn)
    assert len(rows) == 1
    row = rows[0]
    expected_key = f"dlq/venue=kalshi/sha256={digest}.json"
    assert row["reason"] == DeadLetterReason.WRONG_FIELD_TYPE.value
    assert row["venue_market_id"] == record["ticker"]
    assert row["payload_sha256"] == digest
    assert row["object_key"] == expected_key
    assert store.objects[expected_key] == canonical
    assert json.loads(store.objects[expected_key]) == record
    assert version_count(conn) == 0


@pytest.mark.integration
@pytest.mark.postgres
def test_valid_record_writes_version_and_a_second_run_is_a_noop(
    conn: psycopg.Connection[Any], store: FakeStore, settings: Settings
) -> None:
    fixture_bytes = (FIXTURES / "identity_unresolved.json").read_bytes()
    record: dict[str, Any] = json.loads(fixture_bytes)["markets"][0]
    market_id = add_market_row(conn, venue="kalshi", venue_market_id=record["ticker"])
    add_segment(
        conn,
        store,
        venue="kalshi",
        rows=[(TS_RECV_MS, fixture_bytes)],
        object_key="bronze/kalshi/valid.parquet",
    )
    runner.run(conn, store, settings=settings, retry=FAST_RETRY)

    rows = versions(conn)
    assert len(rows) == 1
    version = rows[0]
    assert version["market_id"] == market_id
    assert version["claim_hash"].startswith("v2:")
    assert version["clause_hash"].startswith("v1:")
    assert version["is_open"] is True
    bound = conn.execute(
        "SELECT lower(valid) = TIMESTAMPTZ 'epoch' + %(ts)s * INTERVAL '1 millisecond' "
        "FROM market_version",
        {"ts": TS_RECV_MS},
    ).fetchone()
    assert bound == (True,)
    assert dead_letters(conn) == []

    before_versions = versions(conn)
    before_keys = set(store.objects)
    before_dlq = dead_letters(conn)
    runner.run(conn, store, settings=settings, retry=FAST_RETRY)
    assert versions(conn) == before_versions
    assert set(store.objects) == before_keys
    assert dead_letters(conn) == before_dlq
    assert version_count(conn) == 1


@pytest.mark.integration
@pytest.mark.postgres
def test_missing_market_row_dead_letters_identity_unresolved_then_replay_after_insert(
    conn: psycopg.Connection[Any], store: FakeStore, settings: Settings
) -> None:
    fixture_bytes = (FIXTURES / "identity_unresolved.json").read_bytes()
    record: dict[str, Any] = json.loads(fixture_bytes)["markets"][0]
    ticker = record["ticker"]
    canonical = canonical_bytes(record)
    digest = hashlib.sha256(canonical).hexdigest()
    add_segment(
        conn,
        store,
        venue="kalshi",
        rows=[(TS_RECV_MS, fixture_bytes)],
        object_key="bronze/kalshi/unresolved.parquet",
    )
    runner.run(conn, store, settings=settings, retry=FAST_RETRY)

    rows = dead_letters(conn)
    assert len(rows) == 1
    row = rows[0]
    assert row["reason"] == DeadLetterReason.IDENTITY_UNRESOLVED.value
    assert row["venue_market_id"] == ticker
    assert row["payload_sha256"] == digest
    assert store.objects[f"dlq/venue=kalshi/sha256={digest}.json"] == canonical
    assert version_count(conn) == 0
    assert dead_letter_depth(conn, venue="kalshi") == 1
    assert gauge_value("kalshi") == 1

    add_market_row(conn, venue="kalshi", venue_market_id=ticker)
    runner.replay(conn, store, settings=settings, retry=FAST_RETRY)

    replayed = dead_letters(conn)
    assert len(replayed) == 1
    assert replayed[0]["replayed_at"] is not None
    assert version_count(conn) == 1
    assert versions(conn)[0]["market_id"] == f"kalshi:{ticker}"
    assert dead_letter_depth(conn, venue="kalshi") == 0
    assert gauge_value("kalshi") == 0


@pytest.mark.integration
@pytest.mark.postgres
def test_replay_of_a_still_bad_record_stays_pending_and_updates_in_place(
    conn: psycopg.Connection[Any], store: FakeStore, settings: Settings
) -> None:
    fixture_bytes = (FIXTURES / "kalshi_poison.json").read_bytes()
    add_segment(
        conn,
        store,
        venue="kalshi",
        rows=[(TS_RECV_MS, fixture_bytes)],
        object_key="bronze/kalshi/still-bad.parquet",
    )
    runner.run(conn, store, settings=settings, retry=FAST_RETRY)
    before = dead_letters(conn)
    assert len(before) == 1
    assert before[0]["replayed_at"] is None
    before_keys = set(store.objects)

    runner.replay(conn, store, settings=settings, retry=FAST_RETRY)

    after = dead_letters(conn)
    assert len(after) == 1
    assert after[0]["venue"] == before[0]["venue"]
    assert after[0]["payload_sha256"] == before[0]["payload_sha256"]
    assert after[0]["reason"] == DeadLetterReason.WRONG_FIELD_TYPE.value
    assert after[0]["replayed_at"] is None
    assert set(store.objects) == before_keys
    assert version_count(conn) == 0
    assert gauge_value("kalshi") == dead_letter_depth(conn, venue="kalshi") == 1


@pytest.mark.integration
@pytest.mark.postgres
def test_later_segment_with_changed_claim_closes_and_inserts_versions(
    conn: psycopg.Connection[Any], store: FakeStore, settings: Settings
) -> None:
    first_bytes = (FIXTURES / "identity_unresolved.json").read_bytes()
    record: dict[str, Any] = json.loads(first_bytes)["markets"][0]
    market_id = add_market_row(conn, venue="kalshi", venue_market_id=record["ticker"])
    ts_first = TS_RECV_MS
    ts_second = TS_RECV_MS + 60_000
    add_segment(
        conn,
        store,
        venue="kalshi",
        rows=[(ts_first, first_bytes)],
        object_key="bronze/kalshi/seg-a.parquet",
    )
    runner.run(conn, store, settings=settings, retry=FAST_RETRY)
    first = versions(conn)
    assert len(first) == 1
    assert first[0]["is_open"] is True
    assert first[0]["claim_hash"].startswith("v2:")

    changed = copy.deepcopy(record)
    changed["rules_primary"] = f"{changed['rules_primary']} Amended."
    second_page = json.dumps({"markets": [changed]}, separators=(",", ":")).encode("utf-8")
    add_segment(
        conn,
        store,
        venue="kalshi",
        rows=[(ts_second, second_page)],
        object_key="bronze/kalshi/seg-b.parquet",
    )
    runner.run(conn, store, settings=settings, retry=FAST_RETRY)

    rows = versions(conn)
    assert len(rows) == 2
    old, new = rows
    assert old["version_id"] == first[0]["version_id"]
    assert old["is_open"] is False
    assert old["upper_bound"] == epoch_ms(ts_second)
    assert new["is_open"] is True
    assert new["lower_bound"] == epoch_ms(ts_second)
    assert new["market_id"] == market_id
    assert new["claim_hash"] != old["claim_hash"]
    assert new["claim_hash"].startswith("v2:")
    assert dead_letters(conn) == []


@pytest.mark.integration
@pytest.mark.postgres
def test_put_failure_spends_the_budget_and_writes_no_dead_letter_row(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    failing = PutFailingStore()
    fixture_bytes = (FIXTURES / "missing_required_field.json").read_bytes()
    add_segment(
        conn,
        failing,
        venue="kalshi",
        rows=[(TS_RECV_MS, fixture_bytes)],
        object_key="bronze/kalshi/put-failure.parquet",
    )
    with pytest.raises(ObjectStoreError):
        runner.run(conn, failing, settings=settings, retry=RetryPolicy(max_attempts=1))
    assert failing.put_calls == 1
    assert dead_letters(conn) == []
    assert version_count(conn) == 0


@pytest.mark.integration
@pytest.mark.postgres
def test_get_failure_reraises_after_the_budget(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    failing = GetFailingStore()
    fixture_bytes = (FIXTURES / "identity_unresolved.json").read_bytes()
    add_segment(
        conn,
        failing,
        venue="kalshi",
        rows=[(TS_RECV_MS, fixture_bytes)],
        object_key="bronze/kalshi/get-failure.parquet",
    )
    policy = RetryPolicy(max_attempts=2, base_delay_s=0.001)
    with pytest.raises(ObjectStoreError):
        runner.run(conn, failing, settings=settings, retry=policy)
    assert failing.get_calls == 2
    assert dead_letters(conn) == []
    assert version_count(conn) == 0


@pytest.mark.integration
@pytest.mark.postgres
def test_metrics_count_refusal_reasons_and_track_dlq_depth(
    conn: psycopg.Connection[Any], store: FakeStore, settings: Settings
) -> None:
    page_bytes = (FIXTURES / "page_not_decodable.json").read_bytes()
    poison_bytes = (FIXTURES / "kalshi_poison.json").read_bytes()
    before_page = counter_value("kalshi", DeadLetterReason.PAGE_NOT_DECODABLE)
    before_wrong = counter_value("kalshi", DeadLetterReason.WRONG_FIELD_TYPE)
    add_segment(
        conn,
        store,
        venue="kalshi",
        rows=[(TS_RECV_MS, page_bytes), (TS_RECV_MS + 1, poison_bytes)],
        object_key="bronze/kalshi/metrics.parquet",
    )
    runner.run(conn, store, settings=settings, retry=FAST_RETRY)

    assert counter_value("kalshi", DeadLetterReason.PAGE_NOT_DECODABLE) == before_page + 1
    assert counter_value("kalshi", DeadLetterReason.WRONG_FIELD_TYPE) == before_wrong + 1
    assert len(dead_letters(conn)) == 2
    assert dead_letter_depth(conn, venue="kalshi") == 2
    assert gauge_value("kalshi") == 2
    assert gauge_value("polymarket") == 0

    runner.replay(conn, store, settings=settings, retry=FAST_RETRY)

    assert counter_value("kalshi", DeadLetterReason.PAGE_NOT_DECODABLE) == before_page + 2
    assert counter_value("kalshi", DeadLetterReason.WRONG_FIELD_TYPE) == before_wrong + 2
    assert dead_letter_depth(conn, venue="kalshi") == 2
    assert gauge_value("kalshi") == 2


def deterministic_uniform(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pme.platform.retry.random.uniform", lambda low, high: (low + high) / 2)


@pytest.mark.parametrize("error_type", [ObjectStoreError, psycopg.OperationalError])
def test_with_retry_retries_infrastructure_errors_with_scheduled_delays(
    monkeypatch: pytest.MonkeyPatch, error_type: type[Exception]
) -> None:
    deterministic_uniform(monkeypatch)
    policy = RetryPolicy(max_attempts=3, base_delay_s=0.5, max_delay_s=5.0)
    sleeps: list[float] = []
    attempts: list[int] = []

    def operation() -> str:
        attempts.append(1)
        if len(attempts) < 3:
            raise error_type("simulated infrastructure failure")
        return "ok"

    assert with_retry(operation, retry=policy, sleep=sleeps.append) == "ok"
    assert len(attempts) == 3
    assert sleeps == policy.schedule()


def test_with_retry_passes_other_exceptions_straight_through() -> None:
    policy = RetryPolicy(max_attempts=3)
    sleeps: list[float] = []
    attempts: list[int] = []

    def operation() -> str:
        attempts.append(1)
        raise ValueError("not an infrastructure failure")

    with pytest.raises(ValueError, match="not an infrastructure failure"):
        with_retry(operation, retry=policy, sleep=sleeps.append)
    assert attempts == [1]
    assert sleeps == []


def test_with_retry_does_not_retry_a_non_infrastructure_error_after_a_retry() -> None:
    policy = RetryPolicy(max_attempts=4)
    sleeps: list[float] = []
    attempts: list[int] = []

    def operation() -> str:
        attempts.append(1)
        if len(attempts) == 1:
            raise ObjectStoreError("transient")
        raise ValueError("not retryable")

    with pytest.raises(ValueError, match="not retryable"):
        with_retry(operation, retry=policy, sleep=sleeps.append)
    assert len(attempts) == 2
    assert len(sleeps) == 1


def test_with_retry_reraises_after_exhausting_the_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    deterministic_uniform(monkeypatch)
    policy = RetryPolicy(max_attempts=3, base_delay_s=0.5, max_delay_s=5.0)
    sleeps: list[float] = []
    attempts: list[int] = []

    def operation() -> str:
        attempts.append(1)
        raise ObjectStoreError("still down")

    with pytest.raises(ObjectStoreError, match="still down"):
        with_retry(operation, retry=policy, sleep=sleeps.append)
    assert len(attempts) == 3
    assert sleeps == policy.schedule()


def test_with_retry_makes_one_attempt_when_the_budget_is_one() -> None:
    policy = RetryPolicy(max_attempts=1)
    sleeps: list[float] = []
    attempts: list[int] = []

    def operation() -> str:
        attempts.append(1)
        raise ObjectStoreError("single attempt failed")

    with pytest.raises(ObjectStoreError, match="single attempt failed"):
        with_retry(operation, retry=policy, sleep=sleeps.append)
    assert len(attempts) == 1
    assert sleeps == []


def test_dlq_prefix_defaults_to_dlq_and_honours_the_env_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DLQ_PREFIX", raising=False)
    assert Settings().dlq_prefix == "dlq"  # type: ignore[call-arg]
    monkeypatch.setenv("DLQ_PREFIX", "custom-dlq")
    assert Settings().dlq_prefix == "custom-dlq"  # type: ignore[call-arg]
