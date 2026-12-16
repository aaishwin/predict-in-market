"""Phase 8 acceptance tests.

Each test drives the shipped pollers (`run_cycle`, `run_walk`, `PostgresJournal`, `BronzeWriter`)
against a scripted, 200-only `httpx.MockTransport` and a scratch Postgres database, and asserts
the Phase 8 acceptance clauses from the master plan and the Phase 8 plan:

1. a volatile `last_price` rerun writes more `raw_segment` rows, never fewer;
2. identical bytes at a frozen clock give exactly one `raw_segment` row;
3. a cycle with no sink leaves the canonical tables empty, an incomplete walk run calls the
   sink zero times, and a complete cycle with the store sink writes one row per market across
   two runs;
4. completeness is recorded per run against the latest baseline;
5. a damaged cursor records `duplicate_page_ids` and writes no repeated page;
6. a crash between the bronze write and the checkpoint commit resumes at the cursor;
7. the lane budget, not the 200-only server, sets the request rate;
8. book batches are chunked by the lane budget, with no per-market GET fallback;
9. both CLI entrypoints answer `--help` without settings env.
"""

import asyncio
import io
import json
import os
import re
import secrets
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, LiteralString
from urllib.parse import urlsplit, urlunsplit

import httpx
import polars as pl
import psycopg
import pytest
from fakes import FakeJournal, RecordingWriter
from psycopg import sql
from psycopg.rows import dict_row

from pme.bronze.layout import part_id
from pme.bronze.object_store import ObjectStoreError, PsycopgSegmentInserter, rehash_object
from pme.bronze.writer import BronzeWriter
from pme.contracts.identity import IdentityBatch
from pme.ingest.checkpoint import PostgresJournal, WalkJournal, prepare
from pme.ingest.kalshi_rest import CHANNELS as KALSHI_CHANNELS
from pme.ingest.kalshi_rest import DISCOVERY_CHANNELS as KALSHI_DISCOVERY_CHANNELS
from pme.ingest.kalshi_rest import orderbook_chunk_size
from pme.ingest.kalshi_rest import run_cycle as kalshi_run_cycle
from pme.ingest.poller import FrameWriter, Walk, WalkResult
from pme.ingest.polymarket_rest import CHANNELS as POLYMARKET_CHANNELS
from pme.ingest.polymarket_rest import DISCOVERY_CHANNELS as POLYMARKET_DISCOVERY_CHANNELS
from pme.ingest.polymarket_rest import run_cycle as polymarket_run_cycle
from pme.platform.clock import FakeClock
from pme.platform.pagination import CursorStalled, page_fingerprint
from pme.platform.retry import RetryPolicy
from pme.platform.settings import Settings
from pme.store.market import write_identity
from pme.venues.kalshi.client import KalshiClient
from pme.venues.kalshi.limits import EVENTS as KALSHI_EVENTS_ENDPOINT
from pme.venues.kalshi.limits import MARKETS as KALSHI_MARKETS_ENDPOINT
from pme.venues.kalshi.limits import SERIES_LIST as KALSHI_SERIES_ENDPOINT
from pme.venues.kalshi.limits import InProcessBudget as KalshiBudget
from pme.venues.kalshi.pagination import walk_markets
from pme.venues.polymarket.client import PolymarketClient
from pme.venues.polymarket.limits import GAMMA_MARKETS_KEYSET, WINDOW_S, window_allowance
from pme.venues.polymarket.limits import InProcessBudget as PolymarketBudget

pytestmark = pytest.mark.filterwarnings("error::pytest.PytestUnraisableExceptionWarning")

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURES = Path(__file__).parent / "fixtures"
POLYMARKET_FIXTURES = REPO_ROOT / "tests" / "venues" / "polymarket" / "fixtures"

DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5432/pme"
DSN_VARIABLE = "POSTGRES_DSN"
SCRATCH_NAME = re.compile(r"pme_test_[0-9a-f]{8}")
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
ALEMBIC_TIMEOUT_S = 180

KALSHI_BASE = "https://api.elections.kalshi.com/trade-api/v2"
GAMMA_URL = "https://gamma-api.polymarket.com"
CLOB_URL = "https://clob.polymarket.com"

TS_RECV_S = 1_765_791_600.123
TS_RECV_MS = int(TS_RECV_S * 1000)
INTERVAL_S = 900.0
# A date whose monthly raw_segment partition nothing else in this module creates.
UNPARTITIONED_S = datetime(2026, 2, 10, 12, 0, tzinfo=UTC).timestamp()

FAST_POLICY = RetryPolicy(max_attempts=2, base_delay_s=0.001, max_delay_s=0.001)

EVENTS_FIXTURE = (FIXTURES / "kalshi_events_page_200.json").read_bytes()
SERIES_FIXTURE = (FIXTURES / "kalshi_series_page_200.json").read_bytes()
GAMMA_BASE_MARKET: dict[str, Any] = json.loads(
    (POLYMARKET_FIXTURES / "gamma_markets_keyset_200.json").read_text()
)["markets"][0]
GAMMA_EVENT: dict[str, Any] = json.loads(
    (POLYMARKET_FIXTURES / "gamma_events_200.json").read_text()
)[0]
CLOB_BOOKS_FIXTURE = (POLYMARKET_FIXTURES / "clob_books_200.json").read_bytes()

CANONICAL_TABLES = ("market", "market_version", "outcome", "venue_event", "venue_series")

Handler = Callable[[httpx.Request], httpx.Response]
BooksHandler = Callable[[httpx.Request, int], httpx.Response]


# The scratch database fixture mirrors tests/store/conftest.py, which this directory cannot
# import (that directory is not a package): a `pme_test_<8 hex>` database on a loopback host,
# migrated with the alembic CLI and dropped in teardown, with the same refusal rules so a stray
# POSTGRES_DSN cannot make the fixture drop a database it did not create. It lives here rather
# than in a tests/ingest/conftest.py because pytest would give that file the module name
# `conftest` and shadow tests/conftest.py, breaking tests/platform/test_api.py.


@dataclass(frozen=True)
class ScratchDatabase:
    name: str
    dsn: str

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


def json_response(content: bytes) -> httpx.Response:
    return httpx.Response(200, content=content, headers={"content-type": "application/json"})


class FreeBudget:
    """An unthrottled budget: the tests that are not about pacing must not wait on one."""

    async def acquire(self, endpoint: Any, items: int = 1) -> None:
        return None


class FakeStore:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.puts: list[str] = []

    def put(self, key: str, path: Path) -> None:
        self.puts.append(key)
        self.objects[key] = path.read_bytes()

    def head(self, key: str) -> int | None:
        blob = self.objects.get(key)
        return None if blob is None else len(blob)

    def get(self, key: str) -> bytes:
        return self.objects[key]


class FailingStore(FakeStore):
    """An object store that refuses every put, as S3 does during an outage."""

    def put(self, key: str, path: Path) -> None:
        raise ObjectStoreError(f"put {key}: connection refused")


class FailAfterStore(FakeStore):
    """Serves the first `successes` puts, then refuses every later one."""

    def __init__(self, successes: int) -> None:
        super().__init__()
        self.successes = successes

    def put(self, key: str, path: Path) -> None:
        if len(self.objects) >= self.successes:
            raise ObjectStoreError(f"put {key}: connection refused")
        super().put(key, path)


def make_settings(dsn: str, spill_dir: Path) -> Settings:
    return Settings().model_copy(  # type: ignore[call-arg]
        update={
            "postgres_dsn": dsn,
            "bronze_spill_dir": spill_dir,
            "bronze_rotate_bytes": 1 << 20,
            "bronze_rotate_seconds": 300.0,
            "bronze_buffer_bytes": 1 << 20,
            "spill_buffer_bytes": 1 << 30,
        }
    )


@dataclass
class Bench:
    conn: psycopg.Connection[Any]
    dsn: str
    tmp_path: Path
    created: list[BronzeWriter] = field(default_factory=list)
    built: int = 0

    def writers(
        self, venue: str, channels: Sequence[str], clock: FakeClock
    ) -> tuple[dict[str, BronzeWriter], dict[str, FakeStore]]:
        writers: dict[str, BronzeWriter] = {}
        stores: dict[str, FakeStore] = {}
        for channel in channels:
            self.built += 1
            store = FakeStore()
            writer = BronzeWriter(
                venue=venue,
                channel=channel,
                settings=make_settings(self.dsn, self.tmp_path / f"spill-{self.built}"),
                store=store,
                insert=PsycopgSegmentInserter(self.dsn),
                clock=clock,
                retry=RetryPolicy(max_attempts=1),
            )
            writers[channel] = writer
            stores[channel] = store
            self.created.append(writer)
        return writers, stores

    def close(self) -> None:
        for writer in self.created:
            writer.close(timeout_s=5.0)


@pytest.fixture
def bench(scratch_db: Any, tmp_path: Path) -> Any:
    with psycopg.connect(scratch_db.dsn, autocommit=True) as conn:
        conn.execute("TRUNCATE pipeline_check, ingest_checkpoint, raw_segment")
        holder = Bench(conn=conn, dsn=scratch_db.dsn, tmp_path=tmp_path)
        try:
            yield holder
        finally:
            holder.close()


def query(
    conn: psycopg.Connection[Any],
    statement: LiteralString,
    params: Mapping[str, object] | None = None,
) -> list[dict[str, Any]]:
    # pi-lens-ignore: python-sql-injection
    return list(conn.cursor(row_factory=dict_row).execute(statement, params or {}).fetchall())


def segments(
    conn: psycopg.Connection[Any], *, venue: str | None = None, channel: str | None = None
) -> list[dict[str, Any]]:
    return query(
        conn,
        "SELECT venue, channel, sha256, object_key, byte_size, row_count FROM raw_segment "
        "WHERE (%(venue)s::text IS NULL OR venue = %(venue)s) "
        "AND (%(channel)s::text IS NULL OR channel = %(channel)s) ORDER BY channel, sha256",
        {"venue": venue, "channel": channel},
    )


def segment_counts(conn: psycopg.Connection[Any], venue: str) -> dict[str, int]:
    rows = conn.execute(
        "SELECT channel, count(*) FROM raw_segment WHERE venue = %s GROUP BY channel", (venue,)
    ).fetchall()
    return {str(channel): int(count) for channel, count in rows}


def checkpoint_row(
    conn: psycopg.Connection[Any], venue: str, endpoint: str, canonical_query: str = "limit=100"
) -> dict[str, Any] | None:
    rows = query(
        conn,
        "SELECT cursor, last_fingerprint, pages, updated_at_ms, completed_at_ms "
        "FROM ingest_checkpoint WHERE venue = %(venue)s AND endpoint = %(endpoint)s "
        "AND canonical_query = %(canonical_query)s",
        {"venue": venue, "endpoint": endpoint, "canonical_query": canonical_query},
    )
    return rows[0] if rows else None


def check_rows(conn: psycopg.Connection[Any], check_name: str) -> list[dict[str, Any]]:
    return query(
        conn,
        "SELECT check_name, partition_key, status, mode, last_success_ms, items_seen, "
        "items_expected, completeness_micros, degraded_reason, observed_at_ms "
        "FROM pipeline_check WHERE check_name = %(name)s ORDER BY observed_at_ms, created_at",
        {"name": check_name},
    )


def count_rows(conn: psycopg.Connection[Any], table: str) -> int:
    # pi-lens-ignore: python-sql-injection
    row = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))).fetchone()
    assert row is not None
    return int(row[0])


def clear_canonical(conn: psycopg.Connection[Any]) -> None:
    conn.execute("TRUNCATE venue_series, venue_event, outcome, market, market_version CASCADE")


def stored_payloads(store: FakeStore) -> list[bytes]:
    found: list[bytes] = []
    for blob in store.objects.values():
        found.extend(pl.read_parquet(io.BytesIO(blob))["payload"].to_list())
    return sorted(found)


@dataclass(frozen=True)
class Cycle:
    results: tuple[WalkResult, ...]
    requests: list[httpx.Request]
    timestamps: list[float]


def run_kalshi(
    handler: Handler,
    *,
    clock: FakeClock,
    writers: Mapping[str, FrameWriter],
    journal: WalkJournal,
    budget: Any = None,
    capacity_tokens_per_s: float = 1000.0,
    with_books: bool = False,
    should_stop: Callable[[], bool] | None = None,
    on_canonical: Callable[[IdentityBatch], None] | None = None,
) -> Cycle:
    requests: list[httpx.Request] = []
    timestamps: list[float] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        timestamps.append(clock.monotonic_s())
        return handler(request)

    async def go() -> tuple[WalkResult, ...]:
        mock = httpx.AsyncClient(
            transport=httpx.MockTransport(record), base_url=KALSHI_BASE, follow_redirects=False
        )
        client = KalshiClient(
            KALSHI_BASE,
            budget if budget is not None else FreeBudget(),
            clock,
            client=mock,
            policy=FAST_POLICY,
        )
        try:
            return await kalshi_run_cycle(
                client=client,
                writers=writers,
                journal=journal,
                clock=clock,
                capacity_tokens_per_s=capacity_tokens_per_s,
                with_books=with_books,
                should_stop=should_stop,
                on_canonical=on_canonical,
            )
        finally:
            await mock.aclose()

    return Cycle(results=asyncio.run(go()), requests=requests, timestamps=timestamps)


def run_polymarket(
    handler: Handler,
    *,
    clock: FakeClock,
    writers: Mapping[str, FrameWriter],
    journal: WalkJournal,
    budget: Any = None,
    with_books: bool = False,
    should_stop: Callable[[], bool] | None = None,
    on_canonical: Callable[[IdentityBatch], None] | None = None,
) -> Cycle:
    requests: list[httpx.Request] = []
    timestamps: list[float] = []
    shared = budget if budget is not None else FreeBudget()

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        timestamps.append(clock.monotonic_s())
        return handler(request)

    async def go() -> tuple[WalkResult, ...]:
        transport = httpx.MockTransport(record)
        gamma_mock = httpx.AsyncClient(
            transport=transport, base_url=GAMMA_URL, follow_redirects=False
        )
        clob_mock = httpx.AsyncClient(
            transport=transport, base_url=CLOB_URL, follow_redirects=False
        )
        gamma = PolymarketClient(GAMMA_URL, shared, clock, client=gamma_mock, policy=FAST_POLICY)
        clob = PolymarketClient(CLOB_URL, shared, clock, client=clob_mock, policy=FAST_POLICY)
        try:
            return await polymarket_run_cycle(
                gamma=gamma,
                clob=clob,
                writers=writers,
                journal=journal,
                clock=clock,
                with_books=with_books,
                should_stop=should_stop,
                on_canonical=on_canonical,
            )
        finally:
            await gamma_mock.aclose()
            await clob_mock.aclose()

    return Cycle(results=asyncio.run(go()), requests=requests, timestamps=timestamps)


def kalshi_markets_page(
    tickers: Sequence[str], *, cursor: str = "", last_price: str | None = None
) -> bytes:
    markets: list[dict[str, Any]] = [{"ticker": ticker} for ticker in tickers]
    if last_price is not None and markets:
        markets[0]["last_price"] = last_price
    return json.dumps({"markets": markets, "cursor": cursor}).encode("utf-8")


def kalshi_orderbook_page(batch: int) -> bytes:
    return json.dumps({"orderbooks": [{"ticker": "KX-000", "batch": batch}]}).encode("utf-8")


def kalshi_handler(
    *,
    markets: Callable[[str | None], bytes],
    events: bytes = EVENTS_FIXTURE,
    series: bytes = SERIES_FIXTURE,
    orderbooks: BooksHandler | None = None,
) -> Handler:
    book_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal book_calls
        path = request.url.path
        if path == "/trade-api/v2/markets":
            return json_response(markets(request.url.params.get("cursor")))
        if path == "/trade-api/v2/events":
            return json_response(events)
        if path == "/trade-api/v2/series":
            return json_response(series)
        if path == "/trade-api/v2/markets/orderbooks":
            index = book_calls
            book_calls += 1
            if orderbooks is None:
                return json_response(kalshi_orderbook_page(index))
            return orderbooks(request, index)
        raise AssertionError(f"unexpected request: {request.url}")

    return handler


def polymarket_market(index: int, *, price: str | None = None) -> dict[str, Any]:
    item: dict[str, Any] = {
        **GAMMA_BASE_MARKET,
        "id": str(100_000 + index),
        "clobTokenIds": json.dumps([str(1_000_000 + 2 * index), str(1_000_000 + 2 * index + 1)]),
    }
    if price is not None:
        item["outcomePrices"] = json.dumps([price, price])
    return item


def polymarket_markets_page(
    count: int, *, cursor: str | None = None, price: str | None = None
) -> bytes:
    body: dict[str, Any] = {
        "markets": [polymarket_market(index, price=price) for index in range(count)]
    }
    if cursor is not None:
        body["next_cursor"] = cursor
    return json.dumps(body).encode("utf-8")


def polymarket_events_page() -> bytes:
    return json.dumps({"events": [GAMMA_EVENT]}).encode("utf-8")


# Resolvable pages for the identity pass: unlike `kalshi_markets_page` and
# `polymarket_events_page`, every market carries a binary type, a lifecycle and token ids, and
# the event lists the markets it owns, so the resolver turns them into canonical rows.
IDENTITY_EVENT_TICKER = "KX-EVT-1"
IDENTITY_SERIES_TICKER = "KX-SERIES-1"
IDENTITY_POLYMARKET_EVENT_ID = "1"


def kalshi_identity_markets_page(
    tickers: Sequence[str], *, event_ticker: str = IDENTITY_EVENT_TICKER
) -> bytes:
    markets = [
        {
            "ticker": ticker,
            "event_ticker": event_ticker,
            "market_type": "binary",
            "status": "active",
        }
        for ticker in tickers
    ]
    return json.dumps({"markets": markets, "cursor": ""}).encode("utf-8")


def kalshi_identity_events_page(event_ticker: str = IDENTITY_EVENT_TICKER) -> bytes:
    return json.dumps({"events": [{"event_ticker": event_ticker}], "cursor": ""}).encode("utf-8")


def kalshi_identity_series_page(series_ticker: str = IDENTITY_SERIES_TICKER) -> bytes:
    return json.dumps({"series": [{"ticker": series_ticker, "title": "S"}], "cursor": ""}).encode(
        "utf-8"
    )


def polymarket_identity_events_page(
    market_ids: Sequence[str], *, event_id: str = IDENTITY_POLYMARKET_EVENT_ID
) -> bytes:
    events = [
        {
            "id": event_id,
            "title": "E",
            "markets": [{"id": market_id} for market_id in market_ids],
        }
    ]
    return json.dumps({"events": events}).encode("utf-8")


def kalshi_degraded_events_handler(markets: Callable[[str | None], bytes], status: int) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/trade-api/v2/markets":
            return json_response(markets(request.url.params.get("cursor")))
        if path == "/trade-api/v2/events":
            return httpx.Response(status, json={"code": "internal", "message": "boom"})
        if path == "/trade-api/v2/series":
            return json_response(SERIES_FIXTURE)
        raise AssertionError(f"unexpected request: {request.url}")

    return handler


def polymarket_degraded_events_handler(
    markets: Callable[[str | None], bytes], status: int
) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "gamma-api.polymarket.com":
            if request.url.path == "/markets/keyset":
                return json_response(markets(request.url.params.get("after_cursor")))
            if request.url.path == "/events/keyset":
                return httpx.Response(status, json={"error": "boom"})
            raise AssertionError(f"unexpected gamma request: {request.url}")
        raise AssertionError(f"unexpected host: {request.url}")

    return handler


def clob_books_page(batch: int) -> bytes:
    stamp = str(1_765_791_600_000 + batch).encode("utf-8")
    return CLOB_BOOKS_FIXTURE.replace(
        b'"timestamp": "1765791600000"', b'"timestamp": "' + stamp + b'"', 1
    )


def polymarket_handler(
    *,
    markets: Callable[[str | None], bytes],
    events: bytes | None = None,
    books: BooksHandler | None = None,
) -> Handler:
    event_page = events if events is not None else polymarket_events_page()
    book_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal book_calls
        if request.url.host == "gamma-api.polymarket.com":
            if request.url.path == "/markets/keyset":
                return json_response(markets(request.url.params.get("after_cursor")))
            if request.url.path == "/events/keyset":
                return json_response(event_page)
            raise AssertionError(f"unexpected gamma request: {request.url}")
        if request.url.host == "clob.polymarket.com":
            if request.url.path == "/books" and request.method == "POST":
                index = book_calls
                book_calls += 1
                if books is None:
                    return json_response(clob_books_page(index))
                return books(request, index)
            raise AssertionError(f"unexpected clob request: {request.method} {request.url}")
        raise AssertionError(f"unexpected host: {request.url}")

    return handler


def fake_sleep(clock: FakeClock) -> Callable[..., Any]:
    """Replace asyncio.sleep with a jump of the fake clock, so a refill costs no wall time."""

    real_sleep = asyncio.sleep

    async def sleep(delay: float, result: Any = None) -> Any:
        clock.advance(max(0.0, float(delay)))
        await real_sleep(0)
        return result

    return sleep


# --------------------------------------------------------------------------- 1 & 2: bronze


@pytest.mark.integration
@pytest.mark.postgres
def test_a_volatile_last_price_rerun_writes_more_raw_segment_rows_never_fewer(bench: Bench) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    writers, stores = bench.writers("kalshi", KALSHI_DISCOVERY_CHANNELS, clock)
    journal = PostgresJournal(bench.conn)
    served: list[bytes] = [kalshi_markets_page(["KX-1", "KX-2"], last_price="0.50")]
    handler = kalshi_handler(markets=lambda cursor: served[0])

    first = run_kalshi(handler, clock=clock, writers=writers, journal=journal)
    after_first = segment_counts(bench.conn, "kalshi")
    assert after_first == {"rest_markets": 1, "rest_events": 1, "rest_series": 1}
    first_shas = {row["sha256"] for row in segments(bench.conn, channel="rest_markets")}

    # Frozen clock, unchanged events/series bytes: only last_price moves between the two runs.
    served[0] = kalshi_markets_page(["KX-1", "KX-2"], last_price="0.51")
    second = run_kalshi(handler, clock=clock, writers=writers, journal=journal)
    after_second = segment_counts(bench.conn, "kalshi")

    assert sum(after_second.values()) > sum(after_first.values())
    assert sum(after_second.values()) >= sum(after_first.values())
    assert after_second == {"rest_markets": 2, "rest_events": 1, "rest_series": 1}
    second_shas = {row["sha256"] for row in segments(bench.conn, channel="rest_markets")}
    assert first_shas < second_shas, "run 1's row must still exist and the price change adds one"
    assert len(stores["rest_markets"].objects) == 2
    assert all(result.complete for result in (*first.results, *second.results))


@pytest.mark.integration
@pytest.mark.postgres
def test_a_volatile_price_rerun_writes_more_raw_segment_rows_never_fewer_polymarket(
    bench: Bench,
) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    writers, stores = bench.writers("polymarket", POLYMARKET_DISCOVERY_CHANNELS, clock)
    journal = PostgresJournal(bench.conn)
    served: list[bytes] = [polymarket_markets_page(2, price="0.40")]
    handler = polymarket_handler(markets=lambda cursor: served[0])

    first = run_polymarket(handler, clock=clock, writers=writers, journal=journal)
    after_first = segment_counts(bench.conn, "polymarket")
    assert after_first == {"rest_markets": 1, "rest_events": 1}
    first_shas = {row["sha256"] for row in segments(bench.conn, channel="rest_markets")}

    served[0] = polymarket_markets_page(2, price="0.41")
    second = run_polymarket(handler, clock=clock, writers=writers, journal=journal)
    after_second = segment_counts(bench.conn, "polymarket")

    assert sum(after_second.values()) > sum(after_first.values())
    assert sum(after_second.values()) >= sum(after_first.values())
    assert after_second == {"rest_markets": 2, "rest_events": 1}
    assert first_shas < {row["sha256"] for row in segments(bench.conn, channel="rest_markets")}
    assert len(stores["rest_markets"].objects) == 2
    assert all(result.complete for result in (*first.results, *second.results))


@pytest.mark.integration
@pytest.mark.postgres
def test_identical_bytes_at_a_frozen_clock_write_exactly_one_raw_segment_row(bench: Bench) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    writers, stores = bench.writers("kalshi", KALSHI_DISCOVERY_CHANNELS, clock)
    journal = PostgresJournal(bench.conn)
    handler = kalshi_handler(markets=lambda cursor: kalshi_markets_page(["KX-1", "KX-2"]))

    run_kalshi(handler, clock=clock, writers=writers, journal=journal)
    after_first = segments(bench.conn, venue="kalshi")
    assert [row["channel"] for row in after_first] == ["rest_events", "rest_markets", "rest_series"]

    second = run_kalshi(handler, clock=clock, writers=writers, journal=journal)
    after_second = segments(bench.conn, venue="kalshi")

    assert segment_counts(bench.conn, "kalshi") == {
        "rest_markets": 1,
        "rest_events": 1,
        "rest_series": 1,
    }
    assert [row["sha256"] for row in after_second] == [row["sha256"] for row in after_first]
    for row in after_second:
        assert row["row_count"] == 1
        channel = row["channel"]
        # Content-addressed: the object key is derived from the hash, the stored bytes
        # rehash to it, and the second run re-put the same key instead of writing a new capture.
        assert part_id(row["sha256"]) in row["object_key"]
        assert rehash_object(stores[channel], row["object_key"]) == row["sha256"]
        assert len(stores[channel].objects) == 1
        assert set(stores[channel].puts) == {row["object_key"]}
        assert row["byte_size"] == len(stores[channel].objects[row["object_key"]])
    assert all(result.complete for result in second.results)


@pytest.mark.integration
@pytest.mark.postgres
def test_identical_bytes_at_a_frozen_clock_write_exactly_one_raw_segment_row_polymarket(
    bench: Bench,
) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    writers, stores = bench.writers("polymarket", POLYMARKET_DISCOVERY_CHANNELS, clock)
    journal = PostgresJournal(bench.conn)
    handler = polymarket_handler(markets=lambda cursor: polymarket_markets_page(2))

    run_polymarket(handler, clock=clock, writers=writers, journal=journal)
    after_first = segments(bench.conn, venue="polymarket")
    second = run_polymarket(handler, clock=clock, writers=writers, journal=journal)

    assert segment_counts(bench.conn, "polymarket") == {"rest_markets": 1, "rest_events": 1}
    assert [row["sha256"] for row in segments(bench.conn, venue="polymarket")] == [
        row["sha256"] for row in after_first
    ]
    for row in after_first:
        assert rehash_object(stores[row["channel"]], row["object_key"]) == row["sha256"]
        assert len(stores[row["channel"]].objects) == 1
    assert all(result.complete for result in second.results)


# --------------------------------------------------------------------------- 3: canonical


@pytest.mark.integration
@pytest.mark.postgres
def test_a_cycle_with_no_sink_leaves_every_canonical_table_empty(bench: Bench) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    clear_canonical(bench.conn)

    kalshi_writers, _ = bench.writers("kalshi", KALSHI_CHANNELS, clock)
    kalshi_pages = kalshi_markets_page([f"KX-{index:03d}" for index in range(4)])
    kalshi = run_kalshi(
        kalshi_handler(markets=lambda cursor: kalshi_pages),
        clock=clock,
        writers=kalshi_writers,
        journal=PostgresJournal(bench.conn),
        with_books=True,
    )

    polymarket_writers, _ = bench.writers("polymarket", POLYMARKET_CHANNELS, clock)
    polymarket = run_polymarket(
        polymarket_handler(markets=lambda cursor: polymarket_markets_page(2)),
        clock=clock,
        writers=polymarket_writers,
        journal=PostgresJournal(bench.conn),
        with_books=True,
    )

    assert segment_counts(bench.conn, "kalshi") == {
        "rest_markets": 1,
        "rest_events": 1,
        "rest_series": 1,
        "rest_orderbooks": 1,
    }
    assert segment_counts(bench.conn, "polymarket") == {
        "rest_markets": 1,
        "rest_events": 1,
        "rest_books": 1,
    }
    assert all(result.complete for result in (*kalshi.results, *polymarket.results))
    assert check_rows(bench.conn, "kalshi.rest_markets.baseline") != []
    assert check_rows(bench.conn, "polymarket.rest_markets.baseline") != []

    for table in CANONICAL_TABLES:
        assert count_rows(bench.conn, table) == 0, f"{table} was written in Phase 8"


@pytest.mark.integration
@pytest.mark.postgres
def test_an_incomplete_walk_run_with_a_recording_sink_writes_no_canonical_row(
    bench: Bench,
) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    clear_canonical(bench.conn)
    batches: list[IdentityBatch] = []

    kalshi_writers, _ = bench.writers("kalshi", KALSHI_DISCOVERY_CHANNELS, clock)
    kalshi = run_kalshi(
        kalshi_degraded_events_handler(
            lambda cursor: kalshi_identity_markets_page(["KX-1", "KX-2"]), status=500
        ),
        clock=clock,
        writers=kalshi_writers,
        journal=PostgresJournal(bench.conn),
        on_canonical=batches.append,
    )

    polymarket_writers, _ = bench.writers("polymarket", POLYMARKET_DISCOVERY_CHANNELS, clock)
    polymarket = run_polymarket(
        polymarket_degraded_events_handler(lambda cursor: polymarket_markets_page(2), status=500),
        clock=clock,
        writers=polymarket_writers,
        journal=PostgresJournal(bench.conn),
        on_canonical=batches.append,
    )

    assert batches == [], "an incomplete walk must not hand a batch to the sink"
    assert kalshi.results[0].complete is True
    assert kalshi.results[1].complete is False
    assert kalshi.results[1].degraded_reason == "http_500"
    assert polymarket.results[0].complete is True
    assert polymarket.results[1].complete is False
    assert polymarket.results[1].degraded_reason == "http_500"
    for table in CANONICAL_TABLES:
        assert count_rows(bench.conn, table) == 0, f"{table} was written by an incomplete walk"


@pytest.mark.integration
@pytest.mark.postgres
def test_a_cycle_with_the_store_sink_populates_one_row_per_market_across_two_runs(
    bench: Bench,
) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    clear_canonical(bench.conn)
    conflicts: list[tuple[Any, ...]] = []

    def sink(batch: IdentityBatch) -> None:
        conflicts.append(write_identity(bench.conn, batch))

    kalshi_tickers = ["KX-ID-001", "KX-ID-002", "KX-ID-003"]
    polymarket_market_ids = [str(100_000 + index) for index in range(2)]
    try:
        kalshi_pages = kalshi_identity_markets_page(kalshi_tickers)
        kalshi_journal = PostgresJournal(bench.conn)
        kalshi_writers, _ = bench.writers("kalshi", KALSHI_DISCOVERY_CHANNELS, clock)
        for _ in range(2):
            kalshi = run_kalshi(
                kalshi_handler(
                    markets=lambda cursor: kalshi_pages,
                    events=kalshi_identity_events_page(),
                    series=kalshi_identity_series_page(),
                ),
                clock=clock,
                writers=kalshi_writers,
                journal=kalshi_journal,
                on_canonical=sink,
            )
            assert all(result.complete for result in kalshi.results)
            clock.advance(INTERVAL_S)

        polymarket_pages = polymarket_markets_page(2)
        polymarket_journal = PostgresJournal(bench.conn)
        polymarket_writers, _ = bench.writers("polymarket", POLYMARKET_DISCOVERY_CHANNELS, clock)
        for _ in range(2):
            polymarket = run_polymarket(
                polymarket_handler(
                    markets=lambda cursor: polymarket_pages,
                    events=polymarket_identity_events_page(polymarket_market_ids),
                ),
                clock=clock,
                writers=polymarket_writers,
                journal=polymarket_journal,
                on_canonical=sink,
            )
            assert all(result.complete for result in polymarket.results)
            clock.advance(INTERVAL_S)

        assert len(conflicts) == 4, "each venue ran the identity pass on each of its two runs"
        assert [conflict for batch in conflicts for conflict in batch] == []

        markets = query(
            bench.conn,
            "SELECT market_id, venue, venue_event_id, group_role, group_cardinality, "
            "group_semantics FROM market ORDER BY market_id",
        )
        assert [(row["market_id"], row["venue"]) for row in markets] == [
            ("kalshi:KX-ID-001", "kalshi"),
            ("kalshi:KX-ID-002", "kalshi"),
            ("kalshi:KX-ID-003", "kalshi"),
            ("polymarket:100000", "polymarket"),
            ("polymarket:100001", "polymarket"),
        ]
        assert count_rows(bench.conn, "market") == 5
        assert count_rows(bench.conn, "outcome") == 10
        assert count_rows(bench.conn, "market_version") == 0
        assert query(
            bench.conn, "SELECT venue, venue_id FROM venue_event ORDER BY venue, venue_id"
        ) == [
            {"venue": "kalshi", "venue_id": IDENTITY_EVENT_TICKER},
            {"venue": "polymarket", "venue_id": IDENTITY_POLYMARKET_EVENT_ID},
        ]
        assert query(bench.conn, "SELECT venue, venue_id FROM venue_series ORDER BY venue") == [
            {"venue": "kalshi", "venue_id": IDENTITY_SERIES_TICKER}
        ]

        by_id = {row["market_id"]: row for row in markets}
        for ticker in kalshi_tickers:
            row = by_id[f"kalshi:{ticker}"]
            assert row["venue_event_id"] == IDENTITY_EVENT_TICKER
            assert row["group_role"] == "MEMBER"
            assert row["group_cardinality"] == 3
            assert row["group_semantics"] == "independent"
        for market_id in polymarket_market_ids:
            row = by_id[f"polymarket:{market_id}"]
            assert row["venue_event_id"] == IDENTITY_POLYMARKET_EVENT_ID
            assert row["group_role"] == "MEMBER"
            assert row["group_cardinality"] == 2
            assert row["group_semantics"] == "independent"
    finally:
        clear_canonical(bench.conn)


# --------------------------------------------------------------------------- 4: completeness


@pytest.mark.integration
@pytest.mark.postgres
def test_completeness_is_recorded_per_run_against_the_latest_baseline(bench: Bench) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    writers, _ = bench.writers("kalshi", KALSHI_DISCOVERY_CHANNELS, clock)
    journal = PostgresJournal(bench.conn)
    served: list[bytes] = [kalshi_markets_page(["KX-1", "KX-2"])]
    handler = kalshi_handler(markets=lambda cursor: served[0])

    run_kalshi(handler, clock=clock, writers=writers, journal=journal)
    first = check_rows(bench.conn, "kalshi.rest_markets")
    assert len(first) == 1
    assert first[0]["status"] == "OK"
    assert first[0]["mode"] == "LIVE"
    assert first[0]["last_success_ms"] == first[0]["observed_at_ms"]
    assert first[0]["items_seen"] == 2
    assert first[0]["items_expected"] is None, "no baseline exists yet"
    assert first[0]["completeness_micros"] is None
    baselines = check_rows(bench.conn, "kalshi.rest_markets.baseline")
    assert len(baselines) == 1
    assert baselines[0]["items_expected"] == 2
    assert baselines[0]["items_seen"] is None
    assert baselines[0]["completeness_micros"] is None
    assert baselines[0]["observed_at_ms"] == first[0]["observed_at_ms"]

    # 3 seen against a baseline of 2: 3 * 1_000_000 // 2 = 1_500_000, capped at 1_000_000.
    clock.advance(INTERVAL_S)
    served[0] = kalshi_markets_page(["KX-1", "KX-2", "KX-3"])
    run_kalshi(handler, clock=clock, writers=writers, journal=journal)
    second = check_rows(bench.conn, "kalshi.rest_markets")
    assert len(second) == 2
    assert second[1]["items_expected"] == 2
    assert second[1]["items_seen"] == 3
    assert second[1]["completeness_micros"] == 1_000_000
    baselines = check_rows(bench.conn, "kalshi.rest_markets.baseline")
    assert [row["items_expected"] for row in baselines] == [2, 3]

    # 2 seen against a baseline of 3: 2 * 1_000_000 // 3 = 666_666, a plain ratio.
    clock.advance(INTERVAL_S)
    served[0] = kalshi_markets_page(["KX-1", "KX-2"])
    run_kalshi(handler, clock=clock, writers=writers, journal=journal)
    third = check_rows(bench.conn, "kalshi.rest_markets")
    assert len(third) == 3
    assert third[2]["items_expected"] == 3
    assert third[2]["items_seen"] == 2
    assert third[2]["completeness_micros"] == 666_666
    assert third[2]["status"] == "OK"
    baselines = check_rows(bench.conn, "kalshi.rest_markets.baseline")
    assert [row["items_expected"] for row in baselines] == [2, 3, 2]
    # One row per run, append-only, at three distinct observed_at_ms values.
    assert len({row["observed_at_ms"] for row in third}) == 3
    # Every other walk of the cycle keeps the same convention.
    for check_name, expected in (("kalshi.rest_events", 2), ("kalshi.rest_series", 1)):
        rows = check_rows(bench.conn, check_name)
        assert len(rows) == 3
        assert len(check_rows(bench.conn, f"{check_name}.baseline")) == 3
        assert [row["items_expected"] for row in rows] == [None, expected, expected]
        assert [row["completeness_micros"] for row in rows] == [None, 1_000_000, 1_000_000]


# --------------------------------------------------------------------------- 5: cursor stall


@pytest.mark.integration
@pytest.mark.postgres
def test_a_damaged_kalshi_cursor_records_duplicate_page_ids_and_writes_no_repeated_page(
    bench: Bench,
) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    writers, stores = bench.writers("kalshi", KALSHI_DISCOVERY_CHANNELS, clock)
    journal = PostgresJournal(bench.conn)

    damaged = kalshi_markets_page(["KX-1", "KX-2"], cursor="c1", last_price="0.99")
    script: dict[str | None, bytes] = {
        None: kalshi_markets_page(["KX-1", "KX-2"], cursor="c1"),
        "c1": damaged,
    }
    handler = kalshi_handler(markets=lambda cursor: script[cursor])

    cycle = run_kalshi(handler, clock=clock, writers=writers, journal=journal)
    markets_requests = [r for r in cycle.requests if r.url.path == "/trade-api/v2/markets"]

    assert [r.url.params.get("cursor") for r in markets_requests] == [None, "c1"]
    assert segment_counts(bench.conn, "kalshi") == {
        "rest_markets": 1,
        "rest_events": 1,
        "rest_series": 1,
    }
    assert stored_payloads(stores["rest_markets"]) == [
        kalshi_markets_page(["KX-1", "KX-2"], cursor="c1")
    ], "the stalled page's bytes must not be written"
    degraded = cycle.results[0]
    assert degraded.check_name == "kalshi.rest_markets"
    assert degraded.status == "DEGRADED"
    assert degraded.degraded_reason == "duplicate_page_ids"
    assert degraded.complete is False
    assert degraded.items_seen == 2

    rows = check_rows(bench.conn, "kalshi.rest_markets")
    assert len(rows) == 1
    assert rows[0]["status"] == "DEGRADED"
    assert rows[0]["degraded_reason"] == "duplicate_page_ids"
    assert rows[0]["items_seen"] == 2
    assert rows[0]["last_success_ms"] is None
    assert rows[0]["items_expected"] is None
    assert check_rows(bench.conn, "kalshi.rest_markets.baseline") == []

    state = checkpoint_row(bench.conn, "kalshi", "/markets")
    assert state is not None
    assert state["cursor"] is None, "the checkpoint is reset so the next run starts at page 1"
    assert state["pages"] == 1
    assert state["completed_at_ms"] is not None

    # The walker itself reports the stall as a CursorStalled terminal.
    terminals = asyncio.run(kalshi_terminals(handler, clock))
    assert terminals[0] is None
    assert isinstance(terminals[-1], CursorStalled)

    # The next run starts from page 1 and completes.
    clock.advance(INTERVAL_S)
    healthy: dict[str | None, bytes] = {None: kalshi_markets_page(["KX-9"])}
    second = run_kalshi(
        kalshi_handler(markets=lambda cursor: healthy[cursor]),
        clock=clock,
        writers=writers,
        journal=journal,
    )
    markets_requests = [r for r in second.requests if r.url.path == "/trade-api/v2/markets"]
    assert [r.url.params.get("cursor") for r in markets_requests] == [None]
    resumed = check_rows(bench.conn, "kalshi.rest_markets")[-1]
    assert resumed["status"] == "OK"
    assert resumed["degraded_reason"] is None
    assert resumed["items_seen"] == 1
    assert segment_counts(bench.conn, "kalshi") == {
        "rest_markets": 2,
        "rest_events": 2,
        "rest_series": 2,
    }
    baselines = check_rows(bench.conn, "kalshi.rest_markets.baseline")
    assert [row["items_expected"] for row in baselines] == [1]


async def kalshi_terminals(handler: Handler, clock: FakeClock) -> list[object]:
    mock = httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url=KALSHI_BASE, follow_redirects=False
    )
    try:
        client = KalshiClient(KALSHI_BASE, FreeBudget(), clock, client=mock, policy=FAST_POLICY)
        return [page.terminal async for page in walk_markets(client)]
    finally:
        await mock.aclose()


@pytest.mark.integration
@pytest.mark.postgres
def test_a_damaged_polymarket_cursor_records_duplicate_page_ids_and_writes_no_repeated_page(
    bench: Bench,
) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    writers, stores = bench.writers("polymarket", POLYMARKET_DISCOVERY_CHANNELS, clock)
    journal = PostgresJournal(bench.conn)

    script: dict[str | None, bytes] = {
        None: polymarket_markets_page(1, cursor="c1"),
        "c1": polymarket_markets_page(1, cursor="c1", price="0.99"),
    }
    handler = polymarket_handler(markets=lambda cursor: script[cursor])

    cycle = run_polymarket(handler, clock=clock, writers=writers, journal=journal)
    markets_requests = [r for r in cycle.requests if r.url.path == "/markets/keyset"]

    assert [r.url.params.get("after_cursor") for r in markets_requests] == [None, "c1"]
    assert segment_counts(bench.conn, "polymarket") == {"rest_markets": 1, "rest_events": 1}
    assert stored_payloads(stores["rest_markets"]) == [polymarket_markets_page(1, cursor="c1")]
    assert cycle.results[0].status == "DEGRADED"
    assert cycle.results[0].degraded_reason == "duplicate_page_ids"
    assert cycle.results[0].complete is False

    rows = check_rows(bench.conn, "polymarket.rest_markets")
    assert len(rows) == 1
    assert rows[0]["status"] == "DEGRADED"
    assert rows[0]["degraded_reason"] == "duplicate_page_ids"
    assert rows[0]["last_success_ms"] is None
    assert check_rows(bench.conn, "polymarket.rest_markets.baseline") == []
    state = checkpoint_row(bench.conn, "polymarket", "/markets/keyset")
    assert state is not None
    assert state["cursor"] is None
    assert state["completed_at_ms"] is not None

    clock.advance(INTERVAL_S)
    second = run_polymarket(
        polymarket_handler(markets=lambda cursor: polymarket_markets_page(2)),
        clock=clock,
        writers=writers,
        journal=journal,
    )
    markets_requests = [r for r in second.requests if r.url.path == "/markets/keyset"]
    assert [r.url.params.get("after_cursor") for r in markets_requests] == [None]
    resumed = check_rows(bench.conn, "polymarket.rest_markets")[-1]
    assert resumed["status"] == "OK"
    assert resumed["degraded_reason"] is None
    assert segment_counts(bench.conn, "polymarket") == {"rest_markets": 2, "rest_events": 2}


# --------------------------------------------------------------------------- 6: crash resume


class CrashOnSave(PostgresJournal):
    """Dies between the bronze write and the checkpoint commit, at the chosen save_page call."""

    def __init__(self, conn: psycopg.Connection[Any], fail_at: int = 2) -> None:
        super().__init__(conn)
        self.fail_at = fail_at
        self.calls = 0

    def save_page(
        self,
        walk: Walk,
        *,
        cursor: str | None,
        last_fingerprint: str | None,
        pages: int,
        updated_at_ms: int,
    ) -> None:
        self.calls += 1
        if self.calls == self.fail_at:
            raise RuntimeError("SIGKILL between the bronze write and the checkpoint commit")
        super().save_page(
            walk,
            cursor=cursor,
            last_fingerprint=last_fingerprint,
            pages=pages,
            updated_at_ms=updated_at_ms,
        )


@pytest.mark.integration
@pytest.mark.postgres
def test_a_crash_between_the_bronze_write_and_the_checkpoint_commit_resumes_at_the_cursor(
    bench: Bench,
) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    pages: dict[str | None, bytes] = {
        None: kalshi_markets_page(["KX-1"], cursor="c1"),
        "c1": kalshi_markets_page(["KX-2"], cursor="c2"),
        "c2": kalshi_markets_page(["KX-3"]),
    }
    handler = kalshi_handler(markets=lambda cursor: pages[cursor])

    first_writers, first_stores = bench.writers("kalshi", KALSHI_DISCOVERY_CHANNELS, clock)
    with pytest.raises(RuntimeError, match="checkpoint commit"):
        run_kalshi(
            handler,
            clock=clock,
            writers=first_writers,
            journal=CrashOnSave(bench.conn, fail_at=2),
        )

    state = checkpoint_row(bench.conn, "kalshi", "/markets")
    assert state is not None
    assert state["cursor"] == "c1"
    assert state["pages"] == 1
    assert state["completed_at_ms"] is None
    assert segment_counts(bench.conn, "kalshi") == {"rest_markets": 2}, (
        "page 1 and the un-committed page 2 reached raw_segment; the process died before finish"
    )
    assert stored_payloads(first_stores["rest_markets"]) == sorted([pages[None], pages["c1"]])
    assert check_rows(bench.conn, "kalshi.rest_markets") == []

    # A fresh process: new writers, a new journal over the same Postgres checkpoint.
    second_writers, second_stores = bench.writers("kalshi", KALSHI_DISCOVERY_CHANNELS, clock)
    second = run_kalshi(
        handler, clock=clock, writers=second_writers, journal=PostgresJournal(bench.conn)
    )
    markets_requests = [r for r in second.requests if r.url.path == "/trade-api/v2/markets"]

    assert [r.url.params.get("cursor") for r in markets_requests] == ["c1", "c2"]
    assert stored_payloads(second_stores["rest_markets"]) == sorted([pages["c1"], pages["c2"]])
    assert len(markets_requests) == 2, "page 1 was not refetched"
    counts = segment_counts(bench.conn, "kalshi")
    assert counts == {
        "rest_markets": 3,
        "rest_events": 1,
        "rest_series": 1,
    }, "the refetched page 2 deduped into its one raw_segment row"
    assert len(second_stores["rest_markets"].objects) == 2

    assert second.results[0].complete is True
    assert second.results[0].items_seen == 2
    state = checkpoint_row(bench.conn, "kalshi", "/markets")
    assert state is not None
    assert state["cursor"] is None
    assert state["completed_at_ms"] is not None
    assert state["pages"] == 3
    run_row = check_rows(bench.conn, "kalshi.rest_markets")[-1]
    assert run_row["status"] == "OK"
    assert run_row["items_seen"] == 2
    assert run_row["items_expected"] is None
    assert check_rows(bench.conn, "kalshi.rest_markets.baseline") == [], (
        "a resumed walk saw a mid-catalogue count, so it must not set a baseline"
    )


# --------------------------------------------------------------------------- 7: lane budget


@pytest.mark.parametrize(
    ("capacity", "expected_timestamps"),
    [
        (32, [0.0, 0.0, 0.0, 0.25, 0.5625]),
        (1000, [0.0, 0.0, 0.0, 0.0, 0.0]),
    ],
)
def test_the_rest_lane_budget_not_the_200_only_server_sets_the_request_rate(
    monkeypatch: pytest.MonkeyPatch, capacity: int, expected_timestamps: list[float]
) -> None:
    assert KALSHI_MARKETS_ENDPOINT.cost_tokens == 10
    assert KALSHI_EVENTS_ENDPOINT.cost_tokens == 10
    assert KALSHI_SERIES_ENDPOINT.cost_tokens == 10
    clock = FakeClock(now=TS_RECV_S)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep(clock))
    pages: dict[str | None, bytes] = {
        None: kalshi_markets_page(["KX-1"], cursor="c1"),
        "c1": kalshi_markets_page(["KX-2"], cursor="c2"),
        "c2": kalshi_markets_page(["KX-3"]),
    }
    writers = {channel: RecordingWriter() for channel in KALSHI_DISCOVERY_CHANNELS}
    budget = KalshiBudget(capacity_tokens_per_s=capacity, clock=clock)

    started = time.perf_counter()
    cycle = run_kalshi(
        kalshi_handler(markets=lambda cursor: pages[cursor]),
        clock=clock,
        writers=writers,
        journal=FakeJournal(),
        budget=budget,
    )
    wall_s = time.perf_counter() - started

    assert len(cycle.requests) == 5
    assert all(result.complete for result in cycle.results)
    assert wall_s < 1.0, "the wait is a jump of the fake clock, not a real sleep"
    assert cycle.timestamps == pytest.approx(expected_timestamps)
    spent = len(cycle.requests) * KALSHI_MARKETS_ENDPOINT.cost_tokens
    expected_elapsed = max(0.0, (spent - capacity) / capacity)
    assert expected_elapsed == pytest.approx(expected_timestamps[-1])
    assert clock.monotonic_s() == pytest.approx(expected_elapsed)


def test_the_polymarket_window_budget_not_the_200_only_server_sets_the_request_rate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    allowance = window_allowance("gamma:markets")
    assert allowance == 240, "the gamma:markets pool is 300 per window, derated to 240"
    clock = FakeClock(now=TS_RECV_S)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep(clock))
    body = b'{"markets": []}'
    timestamps: list[float] = []

    def record(request: httpx.Request) -> httpx.Response:
        timestamps.append(clock.monotonic_s())
        return json_response(body)

    async def go() -> list[Any]:
        mock = httpx.AsyncClient(
            transport=httpx.MockTransport(record), base_url=GAMMA_URL, follow_redirects=False
        )
        budget = PolymarketBudget(clock=clock)
        client = PolymarketClient(GAMMA_URL, budget, clock, client=mock, policy=FAST_POLICY)
        try:
            return [
                await client.request(
                    GAMMA_MARKETS_KEYSET, path="/markets/keyset", query=(("limit", "100"),)
                )
                for _ in range(allowance + 5)
            ]
        finally:
            await mock.aclose()

    started = time.perf_counter()
    responses = asyncio.run(go())
    wall_s = time.perf_counter() - started

    assert len(responses) == allowance + 5
    assert all(response.status == 200 and response.raw == body for response in responses)
    assert wall_s < 1.0
    assert timestamps == pytest.approx([0.0] * allowance + [WINDOW_S] * 5)
    assert clock.monotonic_s() == pytest.approx(WINDOW_S)


# --------------------------------------------------------------------------- 8: book chunking


@pytest.mark.integration
@pytest.mark.postgres
def test_250_tickers_on_a_budget_admitting_100_send_100_100_50(
    bench: Bench, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = FakeClock(now=TS_RECV_S)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep(clock))
    prepare(bench.conn, clock)
    tickers = [f"KX-{index:03d}" for index in range(250)]
    writers, stores = bench.writers("kalshi", KALSHI_CHANNELS, clock)
    budget = KalshiBudget(capacity_tokens_per_s=1000, clock=clock)
    assert orderbook_chunk_size(budget.capacity_tokens_per_s) == 100

    cycle = run_kalshi(
        kalshi_handler(
            markets=lambda cursor: kalshi_markets_page(tickers),
            orderbooks=lambda request, index: json_response(kalshi_orderbook_page(index)),
        ),
        clock=clock,
        writers=writers,
        journal=PostgresJournal(bench.conn),
        budget=budget,
        capacity_tokens_per_s=budget.capacity_tokens_per_s,
        with_books=True,
    )
    books = [
        request
        for request in cycle.requests
        if request.url.path == "/trade-api/v2/markets/orderbooks"
    ]

    assert [len(request.url.params.get_list("tickers")) for request in books] == [100, 100, 50]
    assert [t for request in books for t in request.url.params.get_list("tickers")] == tickers
    assert all(request.url.params["depth"] == "100" for request in books)
    assert not [r for r in cycle.requests if r.url.path.endswith("/orderbook")]
    assert segment_counts(bench.conn, "kalshi")["rest_orderbooks"] == 3
    assert len(stores["rest_orderbooks"].objects) == 3
    last = cycle.results[-1]
    assert last.check_name == "kalshi.rest_orderbooks"
    assert last.status == "OK"
    assert last.items_seen == 250


@pytest.mark.integration
@pytest.mark.postgres
def test_250_tickers_on_the_default_rest_lane_send_chunks_of_three(bench: Bench) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    tickers = [f"KX-{index:03d}" for index in range(250)]
    writers, _ = bench.writers("kalshi", KALSHI_CHANNELS, clock)
    budget = KalshiBudget.for_lane(40, clock)
    assert budget.capacity_tokens_per_s == 32, "the default rest lane of 40 derates to 32 tokens/s"
    assert orderbook_chunk_size(budget.capacity_tokens_per_s) == 3

    original = asyncio.sleep
    asyncio.sleep = fake_sleep(clock)
    try:
        cycle = run_kalshi(
            kalshi_handler(
                markets=lambda cursor: kalshi_markets_page(tickers),
                orderbooks=lambda request, index: json_response(kalshi_orderbook_page(index)),
            ),
            clock=clock,
            writers=writers,
            journal=PostgresJournal(bench.conn),
            budget=budget,
            capacity_tokens_per_s=budget.capacity_tokens_per_s,
            with_books=True,
        )
    finally:
        asyncio.sleep = original

    books = [
        request
        for request in cycle.requests
        if request.url.path == "/trade-api/v2/markets/orderbooks"
    ]
    sizes = [len(request.url.params.get_list("tickers")) for request in books]
    assert sizes == [3] * 83 + [1]
    assert [t for request in books for t in request.url.params.get_list("tickers")] == tickers
    assert segment_counts(bench.conn, "kalshi")["rest_orderbooks"] == 84
    last = cycle.results[-1]
    assert last.status == "OK"
    assert last.items_seen == 250
    assert last.pages == 84


@pytest.mark.integration
@pytest.mark.postgres
def test_1200_token_ids_send_three_post_books_and_no_get_book(bench: Bench) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    writers, stores = bench.writers("polymarket", POLYMARKET_CHANNELS, clock)

    cycle = run_polymarket(
        polymarket_handler(
            markets=lambda cursor: polymarket_markets_page(600),
            books=lambda request, index: json_response(clob_books_page(index)),
        ),
        clock=clock,
        writers=writers,
        journal=PostgresJournal(bench.conn),
        budget=PolymarketBudget(clock=clock),
        with_books=True,
    )
    posts = [r for r in cycle.requests if r.url.host == "clob.polymarket.com"]

    assert [(request.method, request.url.path) for request in posts] == [("POST", "/books")] * 3
    assert [len(book_token_ids(request)) for request in posts] == [500, 500, 200]
    assert not [
        request
        for request in cycle.requests
        if request.url.host == "clob.polymarket.com" and request.url.path == "/book"
    ]
    assert segment_counts(bench.conn, "polymarket")["rest_books"] == 3
    assert len(stores["rest_books"].objects) == 3
    last = cycle.results[-1]
    assert last.check_name == "polymarket.rest_books"
    assert last.status == "OK"
    assert last.items_seen == 1200


def book_token_ids(request: httpx.Request) -> list[str]:
    body = json.loads(request.content)
    assert isinstance(body, list)
    return [entry["token_id"] for entry in body]


@pytest.mark.integration
@pytest.mark.postgres
def test_a_failed_kalshi_book_batch_degrades_the_sweep_without_a_per_market_get(
    bench: Bench, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = FakeClock(now=TS_RECV_S)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep(clock))
    prepare(bench.conn, clock)
    tickers = [f"KX-{index:03d}" for index in range(250)]
    writers, _ = bench.writers("kalshi", KALSHI_CHANNELS, clock)
    budget = KalshiBudget(capacity_tokens_per_s=1000, clock=clock)

    def orderbooks(request: httpx.Request, index: int) -> httpx.Response:
        if index == 0:
            return json_response(kalshi_orderbook_page(index))
        return httpx.Response(400, json={"code": "bad_request", "message": "unknown ticker"})

    cycle = run_kalshi(
        kalshi_handler(
            markets=lambda cursor: kalshi_markets_page(tickers),
            orderbooks=orderbooks,
        ),
        clock=clock,
        writers=writers,
        journal=PostgresJournal(bench.conn),
        budget=budget,
        capacity_tokens_per_s=budget.capacity_tokens_per_s,
        with_books=True,
    )
    books = [
        request
        for request in cycle.requests
        if request.url.path == "/trade-api/v2/markets/orderbooks"
    ]

    assert len(books) == 2, "the sweep stops at the failed batch"
    assert not [request for request in cycle.requests if request.url.path.endswith("/orderbook")]
    assert segment_counts(bench.conn, "kalshi")["rest_orderbooks"] == 1
    last = cycle.results[-1]
    assert last.check_name == "kalshi.rest_orderbooks"
    assert last.status == "DEGRADED"
    assert last.complete is False
    assert last.degraded_reason == "http_400"
    assert last.items_seen == 100
    row = check_rows(bench.conn, "kalshi.rest_orderbooks")[-1]
    assert row["status"] == "DEGRADED"
    assert row["degraded_reason"] == "http_400"
    assert row["items_seen"] == 100
    assert check_rows(bench.conn, "kalshi.rest_orderbooks.baseline") == []
    assert len(check_rows(bench.conn, "kalshi.rest_orderbooks")) == 1


@pytest.mark.integration
@pytest.mark.postgres
def test_a_failed_polymarket_books_batch_degrades_the_sweep_without_a_get_fallback(
    bench: Bench,
) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    writers, _ = bench.writers("polymarket", POLYMARKET_CHANNELS, clock)

    def books(request: httpx.Request, index: int) -> httpx.Response:
        if index == 0:
            return json_response(clob_books_page(index))
        return httpx.Response(400, json={"error": "bad token id"})

    cycle = run_polymarket(
        polymarket_handler(
            markets=lambda cursor: polymarket_markets_page(600),
            books=books,
        ),
        clock=clock,
        writers=writers,
        journal=PostgresJournal(bench.conn),
        budget=PolymarketBudget(clock=clock),
        with_books=True,
    )
    posts = [r for r in cycle.requests if r.url.host == "clob.polymarket.com"]

    assert len(posts) == 2
    assert all(request.method == "POST" and request.url.path == "/books" for request in posts)
    assert not [
        request
        for request in cycle.requests
        if request.url.host == "clob.polymarket.com" and request.url.path == "/book"
    ]
    assert segment_counts(bench.conn, "polymarket")["rest_books"] == 1
    last = cycle.results[-1]
    assert last.check_name == "polymarket.rest_books"
    assert last.status == "DEGRADED"
    assert last.complete is False
    assert last.degraded_reason == "http_400"
    assert last.items_seen == 500
    row = check_rows(bench.conn, "polymarket.rest_books")[-1]
    assert row["status"] == "DEGRADED"
    assert row["degraded_reason"] == "http_400"
    assert check_rows(bench.conn, "polymarket.rest_books.baseline") == []


# --------------------------------------------------------------------------- 9: CLI smoke

CLEAN_ENV = {"PATH": os.environ.get("PATH", ""), "HOME": os.environ.get("HOME", "/tmp")}


@pytest.mark.parametrize("module", ["pme.ingest.kalshi_rest", "pme.ingest.polymarket_rest"])
def test_the_entrypoint_help_exits_zero_without_settings_env(module: str) -> None:
    proc = subprocess.run(
        [sys.executable, "-m", module, "--help"],
        cwd=REPO_ROOT,
        env=CLEAN_ENV,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert proc.returncode == 0, f"stderr: {proc.stderr}"
    assert "--once" in proc.stdout
    assert "--interval-s" in proc.stdout
    assert "900" in proc.stdout
    assert "--with-books" in proc.stdout
    assert "default 900" in proc.stdout


@pytest.mark.parametrize("module", ["pme.ingest.kalshi_rest", "pme.ingest.polymarket_rest"])
def test_the_entrypoint_cli_defaults_are_once_off_interval_900_and_no_books(module: str) -> None:
    imported = __import__(module, fromlist=["parse_args"])
    args = imported.parse_args([])
    assert args.once is False
    assert args.interval_s == 900.0
    assert args.with_books is False

    chosen = imported.parse_args(["--once", "--interval-s", "30", "--with-books"])
    assert chosen.once is True
    assert chosen.interval_s == 30.0
    assert chosen.with_books is True


# ------------------------------------------- bronze write failures, replay on resume, run stamps
#
# The three xfail repros of the first QA pass (skipped partition maintenance, an object store
# that refuses every put, two runs in the same millisecond) now assert the fixed behaviour, and
# two more tests cover the retained checkpoint and the replayed page on resume.


def degraded_run_walk(bench: Bench, check_name: str) -> dict[str, Any]:
    rows = check_rows(bench.conn, check_name)
    assert len(rows) == 1, f"{check_name}: expected one run row, got {rows}"
    assert rows[0]["status"] == "DEGRADED"
    assert rows[0]["degraded_reason"] == "bronze_write_failed"
    assert rows[0]["last_success_ms"] is None
    assert rows[0]["items_expected"] is None
    assert rows[0]["completeness_micros"] is None
    assert check_rows(bench.conn, f"{check_name}.baseline") == []
    return rows[0]


@pytest.mark.integration
@pytest.mark.postgres
def test_a_skipped_partition_maintenance_must_not_record_a_healthy_run(bench: Bench) -> None:
    clock = FakeClock(now=UNPARTITIONED_S)
    with psycopg.connect(bench.dsn, autocommit=True) as blocker:
        blocker.execute("SELECT pg_advisory_lock(hashtext('pme.partition_maintenance'))")
        try:
            maintenance = prepare(bench.conn, clock)
            writers, _ = bench.writers("kalshi", KALSHI_DISCOVERY_CHANNELS, clock)
            cycle = run_kalshi(
                kalshi_handler(markets=lambda cursor: kalshi_markets_page(["KX-1", "KX-2"])),
                clock=clock,
                writers=writers,
                journal=PostgresJournal(bench.conn),
            )
        finally:
            blocker.execute("SELECT pg_advisory_unlock_all()")

    assert maintenance.skipped is True, "the test needs partition maintenance to be skipped"
    for result in cycle.results:
        assert result.status == "DEGRADED"
        assert result.degraded_reason == "bronze_write_failed"
        assert result.complete is False
        assert result.items_seen == 0, "the page whose write failed is not counted"
        assert result.pages == 0
    # The upload succeeded; the raw_segment insert is what failed on the missing partition, so
    # no row exists to assert against. What matters is the run record and the checkpoint.
    assert segment_counts(bench.conn, "kalshi") == {}
    for check_name in ("kalshi.rest_markets", "kalshi.rest_events", "kalshi.rest_series"):
        row = degraded_run_walk(bench, check_name)
        assert row["items_seen"] == 0
    for endpoint in ("/markets", "/events", "/series"):
        assert checkpoint_row(bench.conn, "kalshi", endpoint) is None, (
            f"{endpoint} recorded a checkpoint although its first write failed"
        )


@pytest.mark.integration
@pytest.mark.postgres
def test_a_failed_bronze_write_must_not_record_an_ok_run(bench: Bench) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    writers: dict[str, BronzeWriter] = {}
    spill_dirs: dict[str, Path] = {}
    for channel in KALSHI_DISCOVERY_CHANNELS:
        bench.built += 1
        spill_dirs[channel] = bench.tmp_path / f"spill-{bench.built}"
        writer = BronzeWriter(
            venue="kalshi",
            channel=channel,
            settings=make_settings(bench.dsn, spill_dirs[channel]),
            store=FailingStore(),
            insert=PsycopgSegmentInserter(bench.dsn),
            clock=clock,
            retry=RetryPolicy(max_attempts=1),
        )
        writers[channel] = writer
        bench.created.append(writer)

    cycle = run_kalshi(
        kalshi_handler(markets=lambda cursor: kalshi_markets_page(["KX-1", "KX-2"])),
        clock=clock,
        writers=writers,
        journal=PostgresJournal(bench.conn),
    )

    assert segment_counts(bench.conn, "kalshi") == {}, "no write succeeded, so no row exists"
    for result in cycle.results:
        assert result.status == "DEGRADED"
        assert result.degraded_reason == "bronze_write_failed"
        assert result.complete is False
        assert result.items_seen == 0
    for check_name in ("kalshi.rest_markets", "kalshi.rest_events", "kalshi.rest_series"):
        row = degraded_run_walk(bench, check_name)
        assert row["items_seen"] == 0
    for endpoint in ("/markets", "/events", "/series"):
        assert checkpoint_row(bench.conn, "kalshi", endpoint) is None
    for channel, spill_dir in spill_dirs.items():
        pending = list((spill_dir / "pending").glob("*.json"))
        assert len(pending) == 1, f"{channel} dropped the frame instead of spilling it"


@pytest.mark.integration
@pytest.mark.postgres
def test_a_bronze_write_failure_mid_walk_keeps_the_previous_checkpoint(bench: Bench) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    pages: dict[str | None, bytes] = {
        None: kalshi_markets_page(["KX-1"], cursor="c1"),
        "c1": kalshi_markets_page(["KX-2"], cursor="c2"),
        "c2": kalshi_markets_page(["KX-3"]),
    }
    handler = kalshi_handler(markets=lambda cursor: pages[cursor])
    writers: dict[str, BronzeWriter] = {}
    for channel in KALSHI_DISCOVERY_CHANNELS:
        bench.built += 1
        writer = BronzeWriter(
            venue="kalshi",
            channel=channel,
            settings=make_settings(bench.dsn, bench.tmp_path / f"spill-{bench.built}"),
            store=FailAfterStore(1) if channel == "rest_markets" else FakeStore(),
            insert=PsycopgSegmentInserter(bench.dsn),
            clock=clock,
            retry=RetryPolicy(max_attempts=1),
        )
        writers[channel] = writer
        bench.created.append(writer)

    cycle = run_kalshi(handler, clock=clock, writers=writers, journal=PostgresJournal(bench.conn))

    markets = cycle.results[0]
    assert markets.status == "DEGRADED"
    assert markets.degraded_reason == "bronze_write_failed"
    assert markets.complete is False
    assert markets.items_seen == 1, "page 1 is counted; the page whose write failed is not"
    assert markets.pages == 1
    state = checkpoint_row(bench.conn, "kalshi", "/markets")
    assert state is not None
    assert state["cursor"] == "c1", "the previous checkpoint is retained, not advanced"
    assert state["pages"] == 1
    assert state["completed_at_ms"] is None
    assert state["last_fingerprint"] == page_fingerprint("/markets", "limit=100", "KX-1", "KX-1", 1)
    assert segment_counts(bench.conn, "kalshi")["rest_markets"] == 1
    row = check_rows(bench.conn, "kalshi.rest_markets")[-1]
    assert row["status"] == "DEGRADED"
    assert row["degraded_reason"] == "bronze_write_failed"
    assert row["items_seen"] == 1
    assert row["last_success_ms"] is None
    assert check_rows(bench.conn, "kalshi.rest_markets.baseline") == []
    assert [result.status for result in cycle.results[1:]] == ["OK", "OK"]

    # The retained checkpoint resumes the walk at page 2 and completes.
    clock.advance(INTERVAL_S)
    second_writers, _ = bench.writers("kalshi", KALSHI_DISCOVERY_CHANNELS, clock)
    second = run_kalshi(
        handler, clock=clock, writers=second_writers, journal=PostgresJournal(bench.conn)
    )
    market_requests = [r for r in second.requests if r.url.path == "/trade-api/v2/markets"]
    assert [r.url.params.get("cursor") for r in market_requests] == ["c1", "c2"]
    assert second.results[0].complete is True
    assert segment_counts(bench.conn, "kalshi")["rest_markets"] == 3


@pytest.mark.integration
@pytest.mark.postgres
def test_two_runs_in_the_same_millisecond_each_get_a_run_row(bench: Bench) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    writers, _ = bench.writers("kalshi", KALSHI_DISCOVERY_CHANNELS, clock)
    journal = PostgresJournal(bench.conn)
    handler = kalshi_handler(markets=lambda cursor: kalshi_markets_page(["KX-1"]))

    run_kalshi(handler, clock=clock, writers=writers, journal=journal)
    run_kalshi(handler, clock=clock, writers=writers, journal=journal)

    for check_name in ("kalshi.rest_markets", "kalshi.rest_events", "kalshi.rest_series"):
        rows = check_rows(bench.conn, check_name)
        assert [row["observed_at_ms"] for row in rows] == [TS_RECV_MS, TS_RECV_MS + 1]
        assert [row["last_success_ms"] for row in rows] == [TS_RECV_MS, TS_RECV_MS + 1]
        assert all(row["status"] == "OK" for row in rows)
        baselines = check_rows(bench.conn, f"{check_name}.baseline")
        assert [row["observed_at_ms"] for row in baselines] == [TS_RECV_MS, TS_RECV_MS + 1]
        assert all(row["last_success_ms"] == row["observed_at_ms"] for row in baselines)
    markets = check_rows(bench.conn, "kalshi.rest_markets")
    assert [row["items_expected"] for row in markets] == [None, 1]
    assert [row["completeness_micros"] for row in markets] == [None, 1_000_000]


@pytest.mark.integration
@pytest.mark.postgres
def test_a_resumed_cursor_that_ignores_the_cursor_and_replays_the_saved_page_stalls(
    bench: Bench,
) -> None:
    clock = FakeClock(now=TS_RECV_S)
    prepare(bench.conn, clock)
    # Run 1 crashes between the bronze write and the checkpoint commit of page 2, so the
    # checkpoint holds cursor c1 and the fingerprint of page 1.
    pages: dict[str | None, bytes] = {
        None: kalshi_markets_page(["KX-1"], cursor="c1"),
        "c1": kalshi_markets_page(["KX-2"], cursor="c2"),
        "c2": kalshi_markets_page(["KX-3"]),
    }
    first_writers, _ = bench.writers("kalshi", KALSHI_DISCOVERY_CHANNELS, clock)
    with pytest.raises(RuntimeError, match="checkpoint commit"):
        run_kalshi(
            kalshi_handler(markets=lambda cursor: pages[cursor]),
            clock=clock,
            writers=first_writers,
            journal=CrashOnSave(bench.conn, fail_at=2),
        )
    state = checkpoint_row(bench.conn, "kalshi", "/markets")
    assert state is not None
    assert state["cursor"] == "c1"
    assert state["completed_at_ms"] is None
    assert state["last_fingerprint"] == page_fingerprint("/markets", "limit=100", "KX-1", "KX-1", 1)
    assert segment_counts(bench.conn, "kalshi")["rest_markets"] == 2
    shas_before = {row["sha256"] for row in segments(bench.conn, channel="rest_markets")}

    # Run 2: the venue ignores after-cursor c1 and replays page 1, with different bytes so a
    # write of that page would show up as a third raw_segment row.
    replayed: dict[str | None, bytes] = {
        None: kalshi_markets_page(["KX-9"]),
        "c1": kalshi_markets_page(["KX-1"], cursor="c1", last_price="0.99"),
    }
    second_writers, second_stores = bench.writers("kalshi", KALSHI_DISCOVERY_CHANNELS, clock)
    second = run_kalshi(
        kalshi_handler(markets=lambda cursor: replayed[cursor]),
        clock=clock,
        writers=second_writers,
        journal=PostgresJournal(bench.conn),
    )
    market_requests = [r for r in second.requests if r.url.path == "/trade-api/v2/markets"]

    assert [r.url.params.get("cursor") for r in market_requests] == ["c1"]
    assert second_stores["rest_markets"].objects == {}, "the replayed page was written to bronze"
    assert segment_counts(bench.conn, "kalshi")["rest_markets"] == 2
    assert {row["sha256"] for row in segments(bench.conn, channel="rest_markets")} == shas_before
    degraded = second.results[0]
    assert degraded.status == "DEGRADED"
    assert degraded.degraded_reason == "duplicate_page_ids"
    assert degraded.complete is False
    assert degraded.items_seen == 0
    row = check_rows(bench.conn, "kalshi.rest_markets")[-1]
    assert row["status"] == "DEGRADED"
    assert row["degraded_reason"] == "duplicate_page_ids"
    assert row["items_seen"] == 0
    assert row["last_success_ms"] is None
    assert check_rows(bench.conn, "kalshi.rest_markets.baseline") == []
    state = checkpoint_row(bench.conn, "kalshi", "/markets")
    assert state is not None
    assert state["cursor"] is None, "the checkpoint is reset so the next run starts at page 1"
    assert state["completed_at_ms"] is not None
    assert state["pages"] == 1

    # Run 3 starts from page 1 and completes.
    clock.advance(INTERVAL_S)
    healthy: dict[str | None, bytes] = {None: kalshi_markets_page(["KX-9"])}
    third_writers, _ = bench.writers("kalshi", KALSHI_DISCOVERY_CHANNELS, clock)
    third = run_kalshi(
        kalshi_handler(markets=lambda cursor: healthy[cursor]),
        clock=clock,
        writers=third_writers,
        journal=PostgresJournal(bench.conn),
    )
    market_requests = [r for r in third.requests if r.url.path == "/trade-api/v2/markets"]
    assert [r.url.params.get("cursor") for r in market_requests] == [None]
    resumed = check_rows(bench.conn, "kalshi.rest_markets")[-1]
    assert resumed["status"] == "OK"
    assert resumed["degraded_reason"] is None
    assert resumed["items_seen"] == 1
    assert segment_counts(bench.conn, "kalshi")["rest_markets"] == 3
