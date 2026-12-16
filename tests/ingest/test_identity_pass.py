"""Plan Task 6: the identity pass inside the ingest cycle.

Every test drives the shipped `run_cycle` of one venue against an `httpx.MockTransport`
scripted with resolvable discovery payloads, a `FakeClock` and a non-integration
`FakeJournal`, and asserts when the injected `on_canonical` sink is called and what it gets.
"""

import asyncio
import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest
from fakes import FailingWriter, FakeJournal, RecordingWriter, key_of

from pme.bronze.segment import RawFrame
from pme.contracts.enums import GroupRole, GroupSemantics, MarketStatus
from pme.contracts.identity import IdentityBatch, VenueEventIdentity, VenueSeriesIdentity
from pme.ingest import kalshi_rest, polymarket_rest
from pme.ingest.checkpoint import CheckpointState
from pme.ingest.kalshi_rest import DISCOVERY_CHANNELS as KALSHI_DISCOVERY_CHANNELS
from pme.ingest.kalshi_rest import EVENTS_WALK as KALSHI_EVENTS_WALK
from pme.ingest.kalshi_rest import MARKETS_WALK as KALSHI_MARKETS_WALK
from pme.ingest.kalshi_rest import run_cycle as kalshi_run_cycle
from pme.ingest.poller import FrameWriter, WalkResult
from pme.ingest.poller import RecordingWriter as TeeRecordingWriter
from pme.ingest.polymarket_rest import DISCOVERY_CHANNELS as POLYMARKET_DISCOVERY_CHANNELS
from pme.ingest.polymarket_rest import EVENTS_WALK as POLYMARKET_EVENTS_WALK
from pme.ingest.polymarket_rest import MARKETS_WALK as POLYMARKET_MARKETS_WALK
from pme.ingest.polymarket_rest import run_cycle as polymarket_run_cycle
from pme.platform.clock import FakeClock
from pme.platform.retry import RetryPolicy
from pme.venues.kalshi.client import KalshiClient
from pme.venues.polymarket.client import PolymarketClient

REPO_ROOT = Path(__file__).resolve().parents[2]
POLYMARKET_FIXTURES = REPO_ROOT / "tests" / "venues" / "polymarket" / "fixtures"
GAMMA_BASE_MARKET: dict[str, Any] = json.loads(
    (POLYMARKET_FIXTURES / "gamma_markets_keyset_200.json").read_text()
)["markets"][0]

KALSHI_BASE = "https://api.elections.kalshi.com/trade-api/v2"
GAMMA_URL = "https://gamma-api.polymarket.com"
CLOB_URL = "https://clob.polymarket.com"
TS_RECV_S = 1_765_791_600.123
FAST_POLICY = RetryPolicy(max_attempts=2, base_delay_s=0.001, max_delay_s=0.001)

KALSHI_EVENT_TICKER = "KX-EVT-1"
KALSHI_SERIES_TICKER = "KX-SERIES-1"
KALSHI_MARKET_TICKER = "KX-1"
POLYMARKET_MARKET_ID = "200000"
POLYMARKET_EVENT_ID = "1"

Handler = Callable[[httpx.Request], httpx.Response]


# ------------------------------------------------------------------ payloads


def kalshi_market(ticker: str, **overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "ticker": ticker,
        "event_ticker": KALSHI_EVENT_TICKER,
        "market_type": "binary",
        "status": "active",
    }
    payload.update(overrides)
    return payload


def kalshi_markets_page(*markets: dict[str, Any], cursor: str = "") -> bytes:
    return json.dumps({"markets": list(markets), "cursor": cursor}).encode("utf-8")


def kalshi_events_page(*events: dict[str, Any], cursor: str = "") -> bytes:
    return json.dumps({"events": list(events), "cursor": cursor}).encode("utf-8")


def kalshi_series_page(*series: dict[str, Any], cursor: str = "") -> bytes:
    return json.dumps({"series": list(series), "cursor": cursor}).encode("utf-8")


KALSHI_EVENTS = kalshi_events_page({"event_ticker": KALSHI_EVENT_TICKER})
KALSHI_SERIES = kalshi_series_page({"ticker": KALSHI_SERIES_TICKER, "title": "S"})


def polymarket_market(index: int) -> dict[str, Any]:
    return {
        **GAMMA_BASE_MARKET,
        "id": str(int(POLYMARKET_MARKET_ID) + index),
        "clobTokenIds": json.dumps([str(2_000_000 + 2 * index), str(2_000_000 + 2 * index + 1)]),
    }


def polymarket_markets_page(count: int, *, cursor: str | None = None) -> bytes:
    body: dict[str, Any] = {
        "markets": [polymarket_market(index) for index in range(count)],
    }
    if cursor is not None:
        body["next_cursor"] = cursor
    return json.dumps(body).encode("utf-8")


def polymarket_events_page(market_ids: Sequence[str]) -> bytes:
    event = {
        "id": POLYMARKET_EVENT_ID,
        "title": "E",
        "markets": [{"id": market_id} for market_id in market_ids],
    }
    return json.dumps({"events": [event]}).encode("utf-8")


# ------------------------------------------------------------------ fake servers


def json_response(content: bytes) -> httpx.Response:
    return httpx.Response(200, content=content, headers={"content-type": "application/json"})


def error_response(status: int) -> httpx.Response:
    return httpx.Response(
        status, json={"error": "upstream refused"}, headers={"content-type": "application/json"}
    )


class FreeBudget:
    """An unthrottled budget: nothing here is about pacing."""

    async def acquire(self, endpoint: Any, items: int = 1) -> None:
        return None


PayloadSource = bytes | Callable[[str | None], bytes]


def _payload(source: PayloadSource, cursor: str | None) -> bytes:
    return source(cursor) if callable(source) else source


def _page(source: PayloadSource | int, cursor: str | None) -> httpx.Response:
    # An int is the HTTP status this route answers instead of a body, for degraded-walk cases.
    if isinstance(source, int):
        return error_response(source)
    return json_response(_payload(source, cursor))


def kalshi_handler(
    *,
    markets: PayloadSource | int,
    events: PayloadSource | int = KALSHI_EVENTS,
    series: PayloadSource | int = KALSHI_SERIES,
) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        cursor = request.url.params.get("cursor")
        if path == "/trade-api/v2/markets":
            return _page(markets, cursor)
        if path == "/trade-api/v2/events":
            return _page(events, cursor)
        if path == "/trade-api/v2/series":
            return _page(series, cursor)
        raise AssertionError(f"unexpected request: {request.url}")

    return handler


def polymarket_handler(
    *,
    markets: PayloadSource | int,
    events: PayloadSource | int = b"",
) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "gamma-api.polymarket.com":
            cursor = request.url.params.get("after_cursor")
            if request.url.path == "/markets/keyset":
                return _page(markets, cursor)
            if request.url.path == "/events/keyset":
                return _page(events, cursor)
            raise AssertionError(f"unexpected gamma request: {request.url}")
        raise AssertionError(f"unexpected request: {request.url}")

    return handler


# ------------------------------------------------------------------ cycle drivers


@dataclass
class Cycle:
    results: tuple[WalkResult, ...]
    requests: list[httpx.Request]


def run_kalshi(
    handler: Handler,
    *,
    clock: FakeClock,
    writers: Mapping[str, FrameWriter],
    journal: Any,
    on_canonical: Any = None,
    should_stop: Callable[[], bool] | None = None,
) -> Cycle:
    requests: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return handler(request)

    async def go() -> tuple[WalkResult, ...]:
        mock = httpx.AsyncClient(
            transport=httpx.MockTransport(record), base_url=KALSHI_BASE, follow_redirects=False
        )
        client = KalshiClient(KALSHI_BASE, FreeBudget(), clock, client=mock, policy=FAST_POLICY)
        try:
            return await kalshi_run_cycle(
                client=client,
                writers=writers,
                journal=journal,
                clock=clock,
                capacity_tokens_per_s=1000.0,
                should_stop=should_stop,
                on_canonical=on_canonical,
            )
        finally:
            await mock.aclose()

    return Cycle(results=asyncio.run(go()), requests=requests)


def run_polymarket(
    handler: Handler,
    *,
    clock: FakeClock,
    writers: Mapping[str, FrameWriter],
    journal: Any,
    on_canonical: Any = None,
    should_stop: Callable[[], bool] | None = None,
) -> Cycle:
    requests: list[httpx.Request] = []
    shared = FreeBudget()

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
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
                should_stop=should_stop,
                on_canonical=on_canonical,
            )
        finally:
            await gamma_mock.aclose()
            await clob_mock.aclose()

    return Cycle(results=asyncio.run(go()), requests=requests)


def kalshi_writers() -> dict[str, RecordingWriter]:
    return {channel: RecordingWriter() for channel in KALSHI_DISCOVERY_CHANNELS}


def polymarket_writers() -> dict[str, RecordingWriter]:
    return {channel: RecordingWriter() for channel in POLYMARKET_DISCOVERY_CHANNELS}


def resolvable_kalshi_handler() -> Handler:
    return kalshi_handler(markets=kalshi_markets_page(kalshi_market(KALSHI_MARKET_TICKER)))


def resolvable_polymarket_handler() -> Handler:
    return polymarket_handler(
        markets=polymarket_markets_page(1),
        events=polymarket_events_page([POLYMARKET_MARKET_ID]),
    )


# ------------------------------------------------------------------ the sink


@pytest.mark.parametrize("venue", ["kalshi", "polymarket"])
def test_a_degraded_markets_walk_calls_the_sink_zero_times(venue: str) -> None:
    clock = FakeClock(now=TS_RECV_S)
    batches: list[IdentityBatch] = []

    if venue == "kalshi":
        cycle = run_kalshi(
            kalshi_handler(markets=500),
            clock=clock,
            writers=kalshi_writers(),
            journal=FakeJournal(),
            on_canonical=batches.append,
        )
    else:
        cycle = run_polymarket(
            polymarket_handler(markets=500, events=polymarket_events_page([POLYMARKET_MARKET_ID])),
            clock=clock,
            writers=polymarket_writers(),
            journal=FakeJournal(),
            on_canonical=batches.append,
        )

    assert batches == []
    assert cycle.results[0].complete is False
    assert cycle.results[0].degraded_reason == "http_500"


def test_a_complete_kalshi_cycle_hands_one_resolvable_batch_to_the_sink() -> None:
    clock = FakeClock(now=TS_RECV_S)
    batches: list[IdentityBatch] = []
    writers = kalshi_writers()

    cycle = run_kalshi(
        resolvable_kalshi_handler(),
        clock=clock,
        writers=writers,
        journal=FakeJournal(),
        on_canonical=batches.append,
    )

    assert len(batches) == 1
    batch = batches[0]
    assert isinstance(batch, IdentityBatch)
    assert batch.venue == "kalshi"
    assert all(result.complete for result in cycle.results)
    assert [market.market_id for market in batch.markets] == ["kalshi:KX-1"]
    market = batch.markets[0]
    assert market.venue == "kalshi"
    assert market.venue_market_id == KALSHI_MARKET_TICKER
    assert market.venue_event_id == KALSHI_EVENT_TICKER
    assert market.market_type == "binary"
    assert market.status is MarketStatus.ACTIVE
    assert market.group_role is GroupRole.WHOLE
    assert market.group_cardinality == 1
    assert market.group_semantics is GroupSemantics.INDEPENDENT
    assert batch.unresolved == ()
    assert batch.events == (VenueEventIdentity(venue="kalshi", venue_id=KALSHI_EVENT_TICKER),)
    assert batch.series == (
        VenueSeriesIdentity(
            venue="kalshi",
            venue_id=KALSHI_SERIES_TICKER,
            title="S",
        ),
    )


def test_a_complete_polymarket_cycle_hands_one_resolvable_batch_to_the_sink() -> None:
    clock = FakeClock(now=TS_RECV_S)
    batches: list[IdentityBatch] = []
    writers = polymarket_writers()

    cycle = run_polymarket(
        resolvable_polymarket_handler(),
        clock=clock,
        writers=writers,
        journal=FakeJournal(),
        on_canonical=batches.append,
    )

    assert len(batches) == 1
    batch = batches[0]
    assert isinstance(batch, IdentityBatch)
    assert batch.venue == "polymarket"
    assert all(result.complete for result in cycle.results)
    assert [market.market_id for market in batch.markets] == [f"polymarket:{POLYMARKET_MARKET_ID}"]
    market = batch.markets[0]
    assert market.venue == "polymarket"
    assert market.venue_event_id == POLYMARKET_EVENT_ID
    assert market.market_type == "binary"
    assert market.group_role is GroupRole.WHOLE
    assert market.group_cardinality == 1
    assert market.group_semantics is GroupSemantics.INDEPENDENT
    assert batch.unresolved == ()
    assert batch.series == ()


def test_the_tee_writer_still_delegates_every_frame_to_the_real_writers() -> None:
    clock = FakeClock(now=TS_RECV_S)
    batches: list[IdentityBatch] = []
    writers = kalshi_writers()

    run_kalshi(
        resolvable_kalshi_handler(),
        clock=clock,
        writers=writers,
        journal=FakeJournal(),
        on_canonical=batches.append,
    )

    assert batches, "the identity pass must run when the sink is wired"
    assert [frame.market_id for frame in writers["rest_markets"].frames] == ["kalshi:/markets"]
    assert [frame.market_id for frame in writers["rest_events"].frames] == ["kalshi:/events"]
    assert [frame.market_id for frame in writers["rest_series"].frames] == ["kalshi:/series"]


@pytest.mark.parametrize("venue", ["kalshi", "polymarket"])
def test_a_degraded_events_walk_calls_the_sink_zero_times(venue: str) -> None:
    clock = FakeClock(now=TS_RECV_S)
    batches: list[IdentityBatch] = []

    if venue == "kalshi":
        cycle = run_kalshi(
            kalshi_handler(
                markets=kalshi_markets_page(kalshi_market(KALSHI_MARKET_TICKER)),
                events=500,
            ),
            clock=clock,
            writers=kalshi_writers(),
            journal=FakeJournal(),
            on_canonical=batches.append,
        )
    else:
        cycle = run_polymarket(
            polymarket_handler(markets=polymarket_markets_page(1), events=500),
            clock=clock,
            writers=polymarket_writers(),
            journal=FakeJournal(),
            on_canonical=batches.append,
        )

    assert batches == []
    markets_result, events_result = cycle.results[0], cycle.results[1]
    assert markets_result.complete is True
    assert events_result.complete is False
    assert events_result.degraded_reason == "http_500"


@pytest.mark.parametrize("venue", ["kalshi", "polymarket"])
def test_a_stop_requested_after_the_markets_walk_calls_the_sink_zero_times(venue: str) -> None:
    clock = FakeClock(now=TS_RECV_S)
    batches: list[IdentityBatch] = []
    served = {"markets": 0}

    if venue == "kalshi":
        base = resolvable_kalshi_handler()

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/trade-api/v2/markets":
                served["markets"] += 1
            return base(request)

        cycle = run_kalshi(
            handler,
            clock=clock,
            writers=kalshi_writers(),
            journal=FakeJournal(),
            on_canonical=batches.append,
            should_stop=lambda: served["markets"] >= 1,
        )
    else:
        base = resolvable_polymarket_handler()

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/markets/keyset":
                served["markets"] += 1
            return base(request)

        cycle = run_polymarket(
            handler,
            clock=clock,
            writers=polymarket_writers(),
            journal=FakeJournal(),
            on_canonical=batches.append,
            should_stop=lambda: served["markets"] >= 1,
        )

    assert served["markets"] == 1
    assert batches == []
    assert len(cycle.results) == 1, "the cycle stopped after the markets walk"


@pytest.mark.parametrize("venue", ["kalshi", "polymarket"])
def test_a_resumed_markets_walk_that_completes_calls_the_sink_zero_times(venue: str) -> None:
    clock = FakeClock(now=TS_RECV_S)
    batches: list[IdentityBatch] = []
    journal = FakeJournal()

    if venue == "kalshi":
        journal.states[key_of(KALSHI_MARKETS_WALK)] = CheckpointState(
            cursor="c1", last_fingerprint=None, pages=1, completed_at_ms=None
        )
        pages: dict[str | None, bytes] = {
            "c1": kalshi_markets_page(kalshi_market(KALSHI_MARKET_TICKER))
        }
        cycle = run_kalshi(
            kalshi_handler(markets=lambda cursor: pages[cursor]),
            clock=clock,
            writers=kalshi_writers(),
            journal=journal,
            on_canonical=batches.append,
        )
        market_requests = [r for r in cycle.requests if r.url.path == "/trade-api/v2/markets"]
        assert [r.url.params.get("cursor") for r in market_requests] == ["c1"]
    else:
        journal.states[key_of(POLYMARKET_MARKETS_WALK)] = CheckpointState(
            cursor="c1", last_fingerprint=None, pages=1, completed_at_ms=None
        )
        pages = {"c1": polymarket_markets_page(1)}
        cycle = run_polymarket(
            polymarket_handler(
                markets=lambda cursor: pages[cursor],
                events=polymarket_events_page([POLYMARKET_MARKET_ID]),
            ),
            clock=clock,
            writers=polymarket_writers(),
            journal=journal,
            on_canonical=batches.append,
        )
        market_requests = [r for r in cycle.requests if r.url.path == "/markets/keyset"]
        assert [r.url.params.get("after_cursor") for r in market_requests] == ["c1"]

    markets_result = cycle.results[0]
    assert markets_result.complete is True
    assert markets_result.resumed is True
    assert batches == []


@pytest.mark.parametrize("venue", ["kalshi", "polymarket"])
def test_a_resumed_events_walk_that_completes_calls_the_sink_zero_times(venue: str) -> None:
    clock = FakeClock(now=TS_RECV_S)
    batches: list[IdentityBatch] = []
    journal = FakeJournal()

    if venue == "kalshi":
        journal.states[key_of(KALSHI_EVENTS_WALK)] = CheckpointState(
            cursor="c1", last_fingerprint=None, pages=1, completed_at_ms=None
        )
        event_pages: dict[str | None, bytes] = {"c1": KALSHI_EVENTS}
        cycle = run_kalshi(
            kalshi_handler(
                markets=kalshi_markets_page(kalshi_market(KALSHI_MARKET_TICKER)),
                events=lambda cursor: event_pages[cursor],
            ),
            clock=clock,
            writers=kalshi_writers(),
            journal=journal,
            on_canonical=batches.append,
        )
        event_requests = [r for r in cycle.requests if r.url.path == "/trade-api/v2/events"]
        assert [r.url.params.get("cursor") for r in event_requests] == ["c1"]
    else:
        journal.states[key_of(POLYMARKET_EVENTS_WALK)] = CheckpointState(
            cursor="c1", last_fingerprint=None, pages=1, completed_at_ms=None
        )
        event_pages = {"c1": polymarket_events_page([POLYMARKET_MARKET_ID])}
        cycle = run_polymarket(
            polymarket_handler(
                markets=polymarket_markets_page(1),
                events=lambda cursor: event_pages[cursor],
            ),
            clock=clock,
            writers=polymarket_writers(),
            journal=journal,
            on_canonical=batches.append,
        )
        event_requests = [r for r in cycle.requests if r.url.path == "/events/keyset"]
        assert [r.url.params.get("after_cursor") for r in event_requests] == ["c1"]

    events_result = cycle.results[1]
    assert events_result.complete is True
    assert events_result.resumed is True
    assert batches == []


@pytest.mark.parametrize("venue", ["kalshi", "polymarket"])
def test_a_raising_sink_does_not_break_the_cycle(venue: str) -> None:
    clock = FakeClock(now=TS_RECV_S)
    calls: list[IdentityBatch] = []

    def sink(batch: IdentityBatch) -> None:
        calls.append(batch)
        raise RuntimeError("canonical write failed")

    expected_checks: tuple[str, ...]
    if venue == "kalshi":
        cycle = run_kalshi(
            resolvable_kalshi_handler(),
            clock=clock,
            writers=kalshi_writers(),
            journal=FakeJournal(),
            on_canonical=sink,
        )
        expected_checks = (
            "kalshi.rest_markets",
            "kalshi.rest_events",
            "kalshi.rest_series",
        )
    else:
        cycle = run_polymarket(
            resolvable_polymarket_handler(),
            clock=clock,
            writers=polymarket_writers(),
            journal=FakeJournal(),
            on_canonical=sink,
        )
        expected_checks = ("polymarket.rest_markets", "polymarket.rest_events")

    assert len(calls) == 1, "the sink was called once before it raised"
    assert tuple(result.check_name for result in cycle.results) == expected_checks
    assert all(result.complete for result in cycle.results)


# ------------------------------------------------------------------ no sink


def test_without_a_sink_no_identity_pass_runs_and_the_writers_get_every_frame(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock(now=TS_RECV_S)
    writers = kalshi_writers()

    def explode(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("the identity pass ran with no sink wired")

    monkeypatch.setattr(kalshi_rest, "resolve", explode)

    cycle = run_kalshi(
        resolvable_kalshi_handler(),
        clock=clock,
        writers=writers,
        journal=FakeJournal(),
    )

    assert all(result.complete for result in cycle.results)
    assert [frame.market_id for frame in writers["rest_markets"].frames] == ["kalshi:/markets"]
    assert [frame.market_id for frame in writers["rest_events"].frames] == ["kalshi:/events"]
    assert [frame.market_id for frame in writers["rest_series"].frames] == ["kalshi:/series"]


def test_without_a_sink_no_polymarket_identity_pass_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock(now=TS_RECV_S)
    writers = polymarket_writers()

    def explode(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("the identity pass ran with no sink wired")

    monkeypatch.setattr(polymarket_rest, "resolve", explode)

    cycle = run_polymarket(
        resolvable_polymarket_handler(),
        clock=clock,
        writers=writers,
        journal=FakeJournal(),
    )

    assert all(result.complete for result in cycle.results)
    assert [frame.market_id for frame in writers["rest_markets"].frames] == ["polymarket:/markets"]
    assert [frame.market_id for frame in writers["rest_events"].frames] == ["polymarket:/events"]


# ------------------------------------------------------------------ the tee writer


def raw_frame(route: str, *, venue: str = "kalshi") -> RawFrame:
    return RawFrame(
        market_id=f"{venue}:{route}",
        ts_recv_ms=1_765_791_600_000,
        ts_exchange_ms=None,
        conn_epoch=0,
        seq=None,
        clock_value="",
        payload=b"{}",
    )


def test_the_tee_records_nothing_when_the_inner_writer_persists_nothing() -> None:
    frames = [raw_frame("/markets"), raw_frame("/events")]
    recorded: list[RawFrame] = []
    failing = FailingWriter()
    tee = TeeRecordingWriter(failing, recorded)

    assert tee.write_batch(frames) == []
    assert recorded == []
    assert failing.calls == 1
    assert failing.frames == frames, "the inner writer was still called"


def test_the_tee_records_the_frames_the_inner_writer_persisted() -> None:
    frames = [raw_frame("/markets"), raw_frame("/events")]
    recorded: list[RawFrame] = []
    succeeding = FailingWriter(succeed_before=1)
    tee = TeeRecordingWriter(succeeding, recorded)

    assert tee.write_batch(frames) == frames
    assert recorded == frames

    later = [raw_frame("/series")]
    assert tee.write_batch(later) == []
    assert recorded == frames, "a failed batch records nothing more"
