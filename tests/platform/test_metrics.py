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
import uuid

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY, Counter, Gauge, Histogram

from pme.api.app import app
from pme.platform import metrics as metrics_module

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


def _route_labels() -> list[str]:
    """Every `route` label value on the API latency histogram, from the registry."""
    labels: list[str] = []
    for metric in REGISTRY.collect():
        for sample in metric.samples:
            if sample.name.startswith("http_request_duration_ms") and "route" in sample.labels:
                labels.append(sample.labels["route"])
    return labels


def test_a_guessed_url_does_not_become_a_metric_label() -> None:
    """Anchor line 457: label sets are never evicted, so a 404 must not mint one.

    A raw path label turns every guessed URL into a permanent time series, which is
    an unbounded memory leak that an unauthenticated client drives. The oracle is
    the registry: neither requested path may appear as a `route` label, and the
    bounded placeholder must. Asserted as an absence, because the registry is
    process-global and other tests' samples share it.
    """
    client = TestClient(app)
    guessed = [f"/guessed-{uuid.uuid4().hex}" for _ in range(2)]

    for path in guessed:
        assert client.get(path).status_code == 404

    labels = _route_labels()
    for path in guessed:
        assert path not in labels, f"the raw path {path!r} became a metric label"
    assert "unmatched" in labels, labels


def _method_labels() -> list[str]:
    """Every `method` label value on the API latency histogram, from the registry."""
    labels: list[str] = []
    for metric in REGISTRY.collect():
        for sample in metric.samples:
            if sample.name.startswith("http_request_duration_ms") and "method" in sample.labels:
                labels.append(sample.labels["method"])
    return labels


def test_an_invented_http_verb_does_not_become_a_metric_label() -> None:
    """Anchor line 457: the same cardinality rule applies to the `method` label.

    A client may send any token as a method, and every distinct token would be a
    series that is never evicted. The oracle is the registry: the invented verb
    may not appear as a `method` label, and the bounded placeholder must. Asserted
    as an absence plus a presence, because the registry is process-global.
    """
    verb = f"FOOBAR{uuid.uuid4().hex[:6]}"

    response = TestClient(app).request(verb, "/healthz")
    assert response.status_code == 405

    labels = _method_labels()
    assert verb not in labels, f"the invented verb {verb!r} became a metric label"
    assert "other" in labels, labels
    # The label stays informative: a real verb keeps its own value, so a blanket
    # `method="other"` cannot satisfy the assertion above by erasing the dimension.
    assert TestClient(app).get("/healthz").status_code == 200
    assert "GET" in _method_labels(), labels


def test_start_metrics_server_takes_a_port() -> None:
    """Not started: binding a port belongs to the process that owns it, not a test."""
    assert callable(metrics_module.start_metrics_server)
    assert "port" in inspect.signature(metrics_module.start_metrics_server).parameters
