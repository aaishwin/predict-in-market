import functools
import inspect
import os
import re
import subprocess
import sys
import uuid
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY, Counter, Gauge, Histogram

from pme.api.app import app
from pme.platform import metrics as metrics_module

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

BRONZE_GAUGES = (
    "bronze_buffer_depth",
    "bronze_spill_bytes",
)

ALERTS_PATH = Path(__file__).resolve().parents[2] / "deploy" / "alerts.yml"

BRONZE_METRIC_TOKEN = re.compile(r"\b(bronze_[a-z0-9_]+)\b")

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
    client = TestClient(app)
    client.get("/healthz")

    body = client.get("/metrics").text

    assert "http_request_duration_ms_count{" in body
    assert 'route="/healthz"' in body


@pytest.mark.parametrize("metric_name", ANCHOR_METRICS)
def test_metrics_module_declares_every_anchor_metric(metric_name: str) -> None:
    declared = getattr(metrics_module, metric_name, None)

    assert isinstance(declared, Counter | Gauge | Histogram), f"{metric_name} undeclared"


def _registered_sample_names() -> set[str]:
    return {sample.name for metric in REGISTRY.collect() for sample in metric.samples}


@pytest.mark.parametrize("metric_name", BRONZE_GAUGES)
def test_bronze_writer_gauges_exist_in_the_default_registry(metric_name: str) -> None:
    declared = getattr(metrics_module, metric_name, None)
    assert isinstance(declared, Gauge), f"{metric_name} undeclared"
    assert metric_name in _registered_sample_names(), f"{metric_name} not registered"

    label_sets = [
        dict(sample.labels)
        for metric in REGISTRY.collect()
        for sample in metric.samples
        if sample.name == metric_name
    ]
    assert label_sets == [{}], f"{metric_name} carries labels: {label_sets}"


def test_every_bronze_metric_the_rules_name_is_declared() -> None:
    if not ALERTS_PATH.exists():
        pytest.skip(f"{ALERTS_PATH} is not in this checkout")

    text = ALERTS_PATH.read_text(encoding="utf-8")
    named = set(BRONZE_METRIC_TOKEN.findall(text))
    assert {"bronze_buffer_depth", "bronze_spill_bytes"} <= named, sorted(named)

    undeclared = sorted(
        name
        for name in named
        if not isinstance(getattr(metrics_module, name, None), Counter | Gauge | Histogram)
    )
    assert not undeclared, f"alerts.yml reads undeclared metric(s): {undeclared}"


def _route_labels() -> list[str]:
    labels: list[str] = []
    for metric in REGISTRY.collect():
        for sample in metric.samples:
            if sample.name.startswith("http_request_duration_ms") and "route" in sample.labels:
                labels.append(sample.labels["route"])
    return labels


def test_a_guessed_url_does_not_become_a_metric_label() -> None:
    client = TestClient(app)
    guessed = [f"/guessed-{uuid.uuid4().hex}" for _ in range(2)]

    for path in guessed:
        assert client.get(path).status_code == 404

    labels = _route_labels()
    for path in guessed:
        assert path not in labels, f"the raw path {path!r} became a metric label"
    assert "unmatched" in labels, labels


def _method_labels() -> list[str]:
    labels: list[str] = []
    for metric in REGISTRY.collect():
        for sample in metric.samples:
            if sample.name.startswith("http_request_duration_ms") and "method" in sample.labels:
                labels.append(sample.labels["method"])
    return labels


def test_an_invented_http_verb_does_not_become_a_metric_label() -> None:
    verb = f"FOOBAR{uuid.uuid4().hex[:6]}"

    response = TestClient(app).request(verb, "/healthz")
    assert response.status_code == 405

    labels = _method_labels()
    assert verb not in labels, f"the invented verb {verb!r} became a metric label"
    assert "other" in labels, labels
    assert TestClient(app).get("/healthz").status_code == 200
    assert "GET" in _method_labels(), labels


def test_start_metrics_server_takes_a_port() -> None:
    assert callable(metrics_module.start_metrics_server)
    assert "port" in inspect.signature(metrics_module.start_metrics_server).parameters
