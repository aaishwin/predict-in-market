import pathlib
import re

import pytest
from prometheus_client import generate_latest

from pme.platform import metrics as metrics_module

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
ALERTS = REPO_ROOT / "deploy" / "alerts.yml"
SRC = REPO_ROOT / "src"


def test_the_label_set_is_venue_only() -> None:
    assert metrics_module.seq_gap_total._labelnames == ("venue",)


def test_a_market_id_label_is_refused_at_its_only_write_site() -> None:
    with pytest.raises(ValueError, match="Incorrect label names"):
        metrics_module.seq_gap_total.labels(venue="kalshi", market_id="KXBTCD-25DEC31-T100000")


def test_one_venue_is_one_series_in_the_exposition() -> None:
    metrics_module.seq_gap_total.labels(venue="kalshi").inc()

    body = generate_latest().decode()
    samples = [line for line in body.splitlines() if line.startswith("seq_gap_total{")]

    assert samples, body
    for line in samples:
        assert 'venue="kalshi"' in line, line
        assert "market_id" not in line, line
    assert len(samples) == 1, f"one venue must be one series: {samples}"


def test_the_metric_name_survives_in_the_exposition() -> None:
    metrics_module.seq_gap_total.labels(venue="kalshi").inc()

    body = generate_latest().decode()

    assert "# TYPE seq_gap_total counter" in body
    assert 'seq_gap_total{venue="kalshi"}' in body
    assert metrics_module.seq_gap_total._name == "seq_gap"


def _alerts_text() -> str:
    return ALERTS.read_text()


def test_the_seq_gap_alert_still_uses_increase_over_five_minutes() -> None:
    text = _alerts_text()
    block = text[text.index("alert: SeqGapDetected") :]
    block = block[: block.index("- alert:")]

    assert re.search(r"expr:\s*increase\(seq_gap_total\[5m\]\) > 0\s*$", block, re.MULTILINE), block
    assert "for: 0m" in block


def test_the_alert_rule_names_no_label_that_no_longer_exists() -> None:
    text = _alerts_text()
    for line in text.splitlines():
        if "seq_gap_total" in line:
            assert "market_id" not in line, line
            assert "by (" not in line, line


def test_no_alert_rule_in_the_file_mentions_a_market_label_at_all() -> None:
    text = _alerts_text()

    assert "market_id" not in text


def test_no_source_file_writes_seq_gap_total_with_two_labels() -> None:
    offenders: list[str] = []
    for path in sorted(SRC.rglob("*.py")):
        text = path.read_text()
        for match in re.finditer(r"seq_gap_total[^\n]*", text):
            line = match.group(0)
            if "market_id" in line:
                offenders.append(f"{path.relative_to(REPO_ROOT)}: {line}")

    assert offenders == [], offenders


def test_no_source_file_mentions_the_removed_label_pair() -> None:
    offenders: list[str] = []
    for path in sorted(SRC.rglob("*.py")):
        for number, line in enumerate(path.read_text().splitlines(), 1):
            if "seq_gap" in line and "market_id" in line:
                offenders.append(f"{path.relative_to(REPO_ROOT)}:{number}: {line}")

    assert offenders == [], offenders


@pytest.mark.parametrize("relpath", ["deploy/alerts.yml", "deploy/prometheus.yml"])
def test_deploy_config_references_the_metric_by_its_kept_name(relpath: str) -> None:
    path = REPO_ROOT / relpath
    text = path.read_text()

    for line in text.splitlines():
        if "seq_gap" in line.lower():
            assert "seq_gap_created" not in line or relpath == "deploy/prometheus.yml", line
