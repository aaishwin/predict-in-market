"""The metric registry, declared once for every process (anchor lines 412-428).

A metric is declared here only because an SLO rule in `deploy/alerts.yml` or a panel
reads it. Adding a metric with neither is the thing the anchor forbids.
"""

from prometheus_client import Counter, Gauge, Histogram, start_http_server

ws_reconnects_total = Counter("ws_reconnects_total", "Websocket reconnects", ["venue"])
seq_gap_total = Counter(
    # `venue` only. Anchor line 416 asks for a panel and an alert on "any increase in 5 min",
    # and neither groups by market, while a `market_id` label makes this counter one permanent
    # series per market — ~15k of them, on a counter that never evicts. The per-market
    # attribution lives in the logs, which carry `market_id` (anchor line 430).
    "seq_gap_total",
    "Detected sequence gaps in a venue stream",
    ["venue"],
)
contract_validation_failures_total = Counter(
    "contract_validation_failures_total",
    "Frames rejected by contract validation",
    ["venue", "reason_code"],
)
bronze_writes_total = Counter(
    "bronze_writes_total", "Bronze frames written, by outcome", ["outcome"]
)
bronze_write_failures_total = Counter(
    "bronze_write_failures_total", "Bronze write failures; never used without a denominator"
)
ws_interframe_gap_ms = Histogram(
    "ws_interframe_gap_ms",
    "Milliseconds between websocket frames",
    ["venue"],
    buckets=(10, 50, 100, 250, 500, 1000, 2000, 5000),
)
book_age_ms = Histogram(
    "book_age_ms",
    "Age of the book snapshot at read time",
    ["venue"],
    buckets=(100, 250, 500, 1000, 2000, 5000, 10_000, 30_000),
)
dlq_depth = Gauge("dlq_depth", "Dead-letter queue depth", ["venue"])
redis_stream_pending_age_seconds = Gauge(
    "redis_stream_pending_age_seconds",
    "Age of the oldest pending stream entry",
    ["stream"],
)
ladder_computed_total = Counter(
    "ladder_computed_total", "Ladder computations by reason", ["reason"]
)
http_429_total = Counter("http_429_total", "Venue rate-limit responses", ["venue"])
http_request_duration_ms = Histogram(
    "http_request_duration_ms",
    "API request duration",
    ["route", "method"],
    buckets=(10, 25, 50, 100, 200, 500, 1000, 2000),
)
replay_hash_total = Counter("replay_hash_total", "Replay hash comparisons by result", ["result"])


def start_metrics_server(port: int) -> None:
    """Exposition endpoint for a standalone process, exactly as the anchor names it.

    The API process serves the same registry from `pme.api.app` instead.
    """
    start_http_server(port)
