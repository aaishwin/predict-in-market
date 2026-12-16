import argparse
import asyncio
import logging
import math
import signal
import threading
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Final

import more_itertools
import psycopg

from pme.bronze.segment import RawFrame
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
from pme.venues.kalshi.client import KalshiClient
from pme.venues.kalshi.limits import MARKET_ORDERBOOKS, InProcessBudget
from pme.venues.kalshi.pagination import walk_events, walk_markets, walk_series

if TYPE_CHECKING:
    from pme.platform.settings import Settings

_log = logging.getLogger(__name__)

KALSHI: Final = "kalshi"
DEFAULT_INTERVAL_S: Final = 900.0
BOOK_DEPTH: Final = 100
BOOK_TICKERS_MAX: Final = 100  # MARKET_ORDERBOOKS.max_tickers

MARKETS_WALK: Final = Walk(
    venue=KALSHI,
    endpoint="/markets",
    canonical_query="limit=100",
    channel="rest_markets",
    route="/markets",
    check_name="kalshi.rest_markets",
    partition_key="limit=100",
)
EVENTS_WALK: Final = Walk(
    venue=KALSHI,
    endpoint="/events",
    canonical_query="limit=100",
    channel="rest_events",
    route="/events",
    check_name="kalshi.rest_events",
    partition_key="limit=100",
)
# shortcut: the /series list shape (response key "series", id "ticker", payload "cursor") is
# assumed; confirm it from a live capture before trusting the series walk.
SERIES_WALK: Final = Walk(
    venue=KALSHI,
    endpoint="/series",
    canonical_query="limit=100",
    channel="rest_series",
    route="/series",
    check_name="kalshi.rest_series",
    partition_key="limit=100",
)
BOOK_SWEEP: Final = Walk(
    venue=KALSHI,
    endpoint="/markets/orderbooks",
    canonical_query="current",
    channel="rest_orderbooks",
    route="/markets/orderbooks",
    check_name="kalshi.rest_orderbooks",
    partition_key="current",
)
DISCOVERY_CHANNELS: Final = (MARKETS_WALK.channel, EVENTS_WALK.channel, SERIES_WALK.channel)
CHANNELS: Final = (*DISCOVERY_CHANNELS, BOOK_SWEEP.channel)


def orderbook_chunk_size(capacity_tokens_per_s: float) -> int:
    # The venue bills every ticker in a batch at 10 tokens: 100 tickers cost 1000 tokens
    # while the default rest lane derates to 32, so the lane bucket caps the batch size.
    affordable = int(capacity_tokens_per_s) // MARKET_ORDERBOOKS.cost_tokens
    return min(BOOK_TICKERS_MAX, max(1, affordable))


async def run_cycle(
    *,
    client: KalshiClient,
    writers: Mapping[str, FrameWriter],
    journal: WalkJournal,
    clock: Clock,
    capacity_tokens_per_s: float,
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
    markets = await run_walk(
        walk=MARKETS_WALK,
        pages=lambda cursor: walk_markets(client, cursor=cursor),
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
        pages=lambda cursor: walk_events(client, cursor=cursor),
        writer=channel_writers[EVENTS_WALK.channel],
        journal=journal,
        clock=clock,
        mode=mode,
        should_stop=should_stop,
    )
    results.append(events)
    if stop_requested(should_stop):
        return tuple(results)
    results.append(
        await run_walk(
            walk=SERIES_WALK,
            pages=lambda cursor: walk_series(client, cursor=cursor),
            writer=channel_writers[SERIES_WALK.channel],
            journal=journal,
            clock=clock,
            mode=mode,
            should_stop=should_stop,
        )
    )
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
        batch = resolve(KALSHI, recorded)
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
    # channel only sweeps the tickers of a walk that reached its end.
    if with_books and markets.complete and not markets.resumed and markets.ids:
        results.append(
            await sweep_books(
                client=client,
                writer=writers[BOOK_SWEEP.channel],
                journal=journal,
                clock=clock,
                capacity_tokens_per_s=capacity_tokens_per_s,
                tickers=markets.ids,
                mode=mode,
                should_stop=should_stop,
            )
        )
    return tuple(results)


async def sweep_books(
    *,
    client: KalshiClient,
    writer: FrameWriter,
    journal: WalkJournal,
    clock: Clock,
    capacity_tokens_per_s: float,
    tickers: Sequence[str],
    mode: PipelineMode = PipelineMode.LIVE,
    should_stop: Callable[[], bool] | None = None,
) -> WalkResult:
    chunk_size = orderbook_chunk_size(capacity_tokens_per_s)
    batches = [tuple(chunk) for chunk in more_itertools.chunked(tickers, chunk_size)]
    covered = 0
    attempted = 0
    status = "OK"
    degraded_reason: str | None = None
    for batch in batches:
        attempted += 1
        response = await client.get(
            MARKET_ORDERBOOKS,
            query={"tickers": list(batch), "depth": BOOK_DEPTH},
            items=len(batch),
        )
        if not 200 <= response.status < 300:
            status = "DEGRADED"
            degraded_reason = f"http_{response.status}"
            break
        now_ms = int(clock.now_s() * 1000)
        if not writer.write_batch([raw_frame(BOOK_SWEEP, response.raw, ts_recv_ms=now_ms)]):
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
        prog="python -m pme.ingest.kalshi_rest",
        description=("Poll the Kalshi REST discovery routes into bronze, one checkpoint per walk."),
    )
    parser.add_argument("--once", action="store_true", help="run one cycle, then exit")
    parser.add_argument(
        "--interval-s",
        type=positive_seconds,
        default=DEFAULT_INTERVAL_S,
        help="seconds between cycles (default 900)",
    )
    parser.add_argument("--with-books", action="store_true", help="also sweep current orderbooks")
    return parser.parse_args(argv)


async def serve(args: argparse.Namespace, *, settings: "Settings", stop: threading.Event) -> int:
    from pme.bronze.writer import BronzeWriter
    from pme.store.market import write_identity

    clock = SystemClock()
    budget = InProcessBudget.for_lane(settings.kalshi_tier_tokens_per_s_rest, clock)
    client = KalshiClient(settings.kalshi_api_url, budget, clock)
    conn = psycopg.connect(settings.postgres_dsn, autocommit=True)
    journal = PostgresJournal(conn)
    channels = CHANNELS if args.with_books else DISCOVERY_CHANNELS
    writers = {
        channel: BronzeWriter(venue=KALSHI, channel=channel, settings=settings, clock=clock)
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
                client=client,
                writers=writers,
                journal=journal,
                clock=clock,
                capacity_tokens_per_s=budget.capacity_tokens_per_s,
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
