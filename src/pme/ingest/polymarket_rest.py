import argparse
import asyncio
import logging
import math
import signal
import threading
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Final

import more_itertools
import psycopg

from pme.bronze.segment import RawFrame
from pme.contracts import MarketVersion
from pme.contracts.enums import PipelineMode
from pme.contracts.identity import IdentityBatch
from pme.identity.resolver import resolve
from pme.ingest.checkpoint import PostgresJournal, WalkJournal, prepare
from pme.ingest.poller import (
    BRONZE_WRITE_FAILED,
    FrameWriter,
    RecordingWriter,
    Walk,
    WalkResult,
    finish_walk,
    pause,
    raw_frame,
    run_walk,
    stop_requested,
)
from pme.platform.clock import Clock, SystemClock
from pme.platform.http import close_shared_client
from pme.venues.polymarket.client import PolymarketClient
from pme.venues.polymarket.clob import get_books
from pme.venues.polymarket.gamma import MarketPage, list_events_keyset, list_markets_keyset
from pme.venues.polymarket.limits import InProcessBudget

if TYPE_CHECKING:
    from pme.platform.settings import Settings

_log = logging.getLogger(__name__)

POLYMARKET: Final = "polymarket"
DEFAULT_INTERVAL_S: Final = 900.0
BOOK_CHUNK_SIZE: Final = 500  # CLOB_BOOKS.max_ids

MARKETS_WALK: Final = Walk(
    venue=POLYMARKET,
    endpoint="/markets/keyset",
    canonical_query="limit=100",
    channel="rest_markets",
    route="/markets",
    check_name="polymarket.rest_markets",
    partition_key="limit=100",
)
EVENTS_WALK: Final = Walk(
    venue=POLYMARKET,
    endpoint="/events/keyset",
    canonical_query="limit=100",
    channel="rest_events",
    route="/events",
    check_name="polymarket.rest_events",
    partition_key="limit=100",
)
BOOK_SWEEP: Final = Walk(
    venue=POLYMARKET,
    endpoint="/books",
    canonical_query="current",
    channel="rest_books",
    route="/books",
    check_name="polymarket.rest_books",
    partition_key="current",
)
DISCOVERY_CHANNELS: Final = (MARKETS_WALK.channel, EVENTS_WALK.channel)
CHANNELS: Final = (*DISCOVERY_CHANNELS, BOOK_SWEEP.channel)


def page_token_ids(page: MarketPage) -> tuple[str, ...]:
    return tuple(
        outcome.token_id
        for item in page.items
        if isinstance(item, MarketVersion)
        for outcome in item.outcomes
        if outcome.token_id
    )


async def collect_token_ids(
    pages: AsyncIterator[MarketPage], tokens: list[str]
) -> AsyncIterator[MarketPage]:
    async for page in pages:
        tokens.extend(page_token_ids(page))
        yield page


async def run_cycle(
    *,
    gamma: PolymarketClient,
    clob: PolymarketClient,
    writers: Mapping[str, FrameWriter],
    journal: WalkJournal,
    clock: Clock,
    with_books: bool = False,
    mode: PipelineMode = PipelineMode.LIVE,
    should_stop: Callable[[], bool] | None = None,
    on_canonical: Callable[[IdentityBatch], None] | None = None,
) -> tuple[WalkResult, ...]:
    recorded: list[RawFrame] = []
    channel_writers: Mapping[str, FrameWriter] = (
        {channel: RecordingWriter(writers[channel], recorded) for channel in DISCOVERY_CHANNELS}
        if on_canonical is not None
        else writers
    )
    results: list[WalkResult] = []
    tokens: list[str] = []
    markets = await run_walk(
        walk=MARKETS_WALK,
        pages=lambda cursor: collect_token_ids(
            list_markets_keyset(gamma, clock=clock, cursor=cursor), tokens
        ),
        writer=channel_writers[MARKETS_WALK.channel],
        journal=journal,
        clock=clock,
        mode=mode,
        should_stop=should_stop,
    )
    results.append(markets)
    if stop_requested(should_stop):
        return tuple(results)
    events = await run_walk(
        walk=EVENTS_WALK,
        pages=lambda cursor: list_events_keyset(gamma, clock=clock, cursor=cursor),
        writer=channel_writers[EVENTS_WALK.channel],
        journal=journal,
        clock=clock,
        mode=mode,
        should_stop=should_stop,
    )
    results.append(events)
    if stop_requested(should_stop):
        return tuple(results)
    # A resumed walk's tee holds only the tail of the catalogue, so group_cardinality
    # would come from a partial count; only a full markets and events walk resolves.
    if (
        on_canonical is not None
        and markets.complete
        and events.complete
        and not markets.resumed
        and not events.resumed
    ):
        batch = resolve(POLYMARKET, recorded)
        _log.info(
            "ingest.identity.batch",
            extra={
                "venue": batch.venue,
                "markets": len(batch.markets),
                "unresolved": len(batch.unresolved),
            },
        )
        try:
            on_canonical(batch)
        except Exception:
            # A canonical write failure must not kill the poll loop or lose the bronze frames
            # and checkpoints already committed; the next cycle runs the pass again.
            _log.exception("ingest.identity.failed", extra={"venue": batch.venue})
    # A partial catalogue would set a baseline smaller than the venue's, so the expensive
    # channel only sweeps the token ids of a walk that reached its end.
    if with_books and markets.complete and not markets.resumed and tokens:
        results.append(
            await sweep_books(
                clob=clob,
                writer=writers[BOOK_SWEEP.channel],
                journal=journal,
                clock=clock,
                token_ids=tokens,
                mode=mode,
                should_stop=should_stop,
            )
        )
    return tuple(results)


async def sweep_books(
    *,
    clob: PolymarketClient,
    writer: FrameWriter,
    journal: WalkJournal,
    clock: Clock,
    token_ids: Sequence[str],
    mode: PipelineMode = PipelineMode.LIVE,
    should_stop: Callable[[], bool] | None = None,
) -> WalkResult:
    unique = more_itertools.unique_everseen(token_ids)
    batches = [tuple(chunk) for chunk in more_itertools.chunked(unique, BOOK_CHUNK_SIZE)]
    covered = 0
    attempted = 0
    status = "OK"
    degraded_reason: str | None = None
    for batch in batches:
        attempted += 1
        result = await get_books(clob, clock=clock, token_ids=batch)
        if not 200 <= result.response.status < 300:
            status = "DEGRADED"
            degraded_reason = f"http_{result.response.status}"
            break
        now_ms = int(clock.now_s() * 1000)
        if not writer.write_batch([raw_frame(BOOK_SWEEP, result.response.raw, ts_recv_ms=now_ms)]):
            _log.warning(
                "ingest.books.bronze_write_failed",
                extra={"check_name": BOOK_SWEEP.check_name, "batch": attempted},
            )
            status = "DEGRADED"
            degraded_reason = BRONZE_WRITE_FAILED
            break
        covered += len(batch)
        if stop_requested(should_stop):
            status = "STOPPED"
            break
    return finish_walk(
        journal,
        BOOK_SWEEP,
        WalkResult(
            check_name=BOOK_SWEEP.check_name,
            status=status,
            items_seen=covered,
            pages=attempted,
            degraded_reason=degraded_reason,
            complete=status == "OK",
            ids=(),
        ),
        observed_at_ms=int(clock.now_s() * 1000),
        mode=mode,
        checkpoint="keep",
        write_baseline=status == "OK" and covered > 0,
    )


def positive_seconds(text: str) -> float:
    try:
        value = float(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"not a number of seconds: {text!r}") from exc
    if not value > 0 or math.isinf(value):
        raise argparse.ArgumentTypeError(f"not a positive number of seconds: {text!r}")
    return value


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m pme.ingest.polymarket_rest",
        description=(
            "Poll the Polymarket Gamma discovery routes into bronze, one checkpoint per walk."
        ),
    )
    parser.add_argument("--once", action="store_true", help="run one cycle, then exit")
    parser.add_argument(
        "--interval-s",
        type=positive_seconds,
        default=DEFAULT_INTERVAL_S,
        help="seconds between cycles (default 900)",
    )
    parser.add_argument("--with-books", action="store_true", help="also sweep current books")
    return parser.parse_args(argv)


async def serve(args: argparse.Namespace, *, settings: "Settings", stop: threading.Event) -> int:
    from pme.bronze.writer import BronzeWriter
    from pme.store.market import write_identity

    clock = SystemClock()
    budget = InProcessBudget(clock=clock)
    gamma = PolymarketClient(settings.pm_gamma_url, budget, clock)
    clob = PolymarketClient(settings.pm_clob_url, budget, clock)
    conn = psycopg.connect(settings.postgres_dsn, autocommit=True)
    journal = PostgresJournal(conn)
    channels = CHANNELS if args.with_books else DISCOVERY_CHANNELS
    writers = {
        channel: BronzeWriter(venue=POLYMARKET, channel=channel, settings=settings, clock=clock)
        for channel in channels
    }

    def sink(batch: IdentityBatch) -> None:
        conflicts = write_identity(conn, batch)
        if conflicts:
            _log.warning(
                "identity.token_conflicts",
                extra={
                    "venue": batch.venue,
                    "conflicts": [conflict.venue_market_id for conflict in conflicts],
                },
            )

    try:
        while True:
            prepare(conn, clock)
            results = await run_cycle(
                gamma=gamma,
                clob=clob,
                writers=writers,
                journal=journal,
                clock=clock,
                with_books=args.with_books,
                should_stop=stop.is_set,
                on_canonical=sink,
            )
            for result in results:
                _log.info(
                    "ingest.cycle.walk",
                    extra={
                        "check_name": result.check_name,
                        "status": result.status,
                        "items_seen": result.items_seen,
                        "pages": result.pages,
                        "degraded_reason": result.degraded_reason,
                    },
                )
            if args.once or stop.is_set():
                return 0
            await pause(args.interval_s, stop=stop, clock=clock)
            if stop.is_set():
                return 0
    finally:
        for writer in writers.values():
            writer.close()
        conn.close()
        await close_shared_client()


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    from pme.platform.logging import configure_logging
    from pme.platform.settings import settings

    configure_logging(settings.log_level)
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda _signum, _frame: stop.set())
    return asyncio.run(serve(args, settings=settings, stop=stop))


if __name__ == "__main__":
    raise SystemExit(main())
