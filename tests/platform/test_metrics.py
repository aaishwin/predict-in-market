"""The exposition endpoint (anchor lines 412-428, 540; Decision 3).

`/metrics` is served as a plain route rather than `mount`, so the assertion that it is
not a 307 is the regression this file exists to keep: a scraper configured with
`metrics_path: /metrics` does not follow a redirect to `/metrics/`.

The exposure test runs the scrape in a child process that imports *only* the app. Doing
it in-process would import `pme.platform.metrics` first and register the metrics under
test, which is exactly the mistake that hides an unregistered registry.
"""



import functools
import inspect
import os
import subprocess
import sys

import pytest
from fastapi.testclient import TestClient
from prometheus_client import Counter, Gauge, Histogram

from pme.api.app import app  # type: ignore[import-untyped]
from pme.platform import metrics as metrics_module  # type: ignore[import-untyped]

# Anchor lines 415-427: every metric with an SLO or an alert behind it.
ANCHOR_METRICS = (
    "ws_reconnects_total",
    "seq_gap_total",
    "contract_validation_failures_total",
    "bronze_writes_total",
    "bronze_write_failures_total",
    "ws_interframe_gap_ms",
    "book_age_ms",
    "dlq_depth",
    "redis_stream_pending_age_seconds",
    "ladder_computed_total",
    "http_429_total",
    "http_request_duration_ms",
    "replay_hash_total",
)

# The SLO and gap names a scrape of the API process is expected to carry.
SLO_METRICS = (
    "ws_interframe_gap_ms",
    "seq_gap_total",
    "dlq_depth",
    "bronze_writes_total",
    "book_age_ms",
    "http_request_duration_ms",
    "replay_hash_total",
)

SCRAPE_CODE = (
    "from fastapi.testclient import TestClient\n"
    "from pme.api.app import app\n"
    "print(TestClient(app).get('/metrics').text)\n"
)


def test_metrics_serves_exposition_text_without_redirect() -> None:
    response = TestClient(app).get("/metrics")

    assert response.status_code == 200
    assert response.status_code != 307
    assert "location" not in response.headers
    assert response.headers["content-type"].startswith("text/plain")
    assert "python_info" in response.text


@functools.cache
def scraped_api_process_body() -> str:
    """Exposition text from a process that imported nothing but `pme.api.app`."""
    env = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
    result = subprocess.run(
        [sys.executable, "-c", SCRAPE_CODE],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


@pytest.mark.parametrize("metric_name", SLO_METRICS)
def test_a_scraped_api_process_exposes_slo_and_gap_metrics(metric_name: str) -> None:
    assert metric_name in scraped_api_process_body(), (
        f"{metric_name} missing from a fresh API process's /metrics"
    )


def test_a_request_lands_in_the_api_latency_histogram() -> None:
    """The API latency SLO needs a writer, not only a declaration (anchor line 457)."""
    client = TestClient(app)
    client.get("/healthz")

    body = client.get("/metrics").text

    assert "http_request_duration_ms_count{" in body
    assert 'route="/healthz"' in body


@pytest.mark.parametrize("metric_name", ANCHOR_METRICS)
def test_metrics_module_declares_every_anchor_metric(metric_name: str) -> None:
    declared = getattr(metrics_module, metric_name, None)

    assert isinstance(declared, Counter | Gauge | Histogram), f"{metric_name} undeclared"


def test_start_metrics_server_takes_a_port() -> None:
    """Not started: binding a port belongs to the process that owns it, not a test."""
    assert callable(metrics_module.start_metrics_server)
    assert "port" in inspect.signature(metrics_module.start_metrics_server).parameters
