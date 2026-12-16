"""Contract probe: field-set diffing against pinned OpenAPI manifests and drift reporting."""

import json
from pathlib import Path
from typing import Any

import pytest

from pme.normalize.contract_probe import (
    declared_paths,
    diff_paths,
    key_paths,
    main,
    observed_paths,
    probe,
)

OPENAPI = Path(__file__).parent / "fixtures" / "openapi"
IDENTITY_FIXTURES = Path(__file__).parent.parent / "identity" / "fixtures"
MANIFESTS = ("kalshi_market.json", "polymarket_market.json")


def copy_manifests(tmp_path: Path) -> Path:
    manifests = tmp_path / "manifests"
    manifests.mkdir(exist_ok=True)
    for name in MANIFESTS:
        (manifests / name).write_bytes((OPENAPI / name).read_bytes())
    return manifests


def write_captures(
    fixtures: Path,
    kalshi_records: list[dict[str, Any]],
    polymarket_records: list[dict[str, Any]],
) -> None:
    fixtures.mkdir(parents=True, exist_ok=True)
    (fixtures / "kalshi_markets_top500.json").write_text(
        json.dumps({"markets": kalshi_records}), encoding="utf-8"
    )
    (fixtures / "polymarket_markets_top500.json").write_text(
        json.dumps({"markets": polymarket_records}), encoding="utf-8"
    )


def test_key_paths_are_top_level_property_names() -> None:
    assert key_paths({"a": 1, "b": {"c": 2}}) == {"a", "b"}
    assert key_paths({}) == set()


def test_observed_paths_is_the_union_over_records() -> None:
    assert observed_paths([{"a": 1}, {"b": 2, "a": 3}]) == {"a", "b"}
    assert observed_paths([]) == set()


def test_diff_paths_returns_sorted_undeclared_and_declared_absent() -> None:
    assert diff_paths({"b", "a"}, {"b", "c"}) == {
        "undeclared": ["a"],
        "declared_absent": ["c"],
    }
    assert diff_paths(set(), set()) == {"undeclared": [], "declared_absent": []}


def test_declared_paths_reads_a_valid_manifest() -> None:
    assert declared_paths({"paths": ["ticker", "close_time", "ticker"]}) == {
        "ticker",
        "close_time",
    }


@pytest.mark.parametrize(
    "manifest",
    [
        {},
        {"paths": "ticker"},
        {"paths": {"ticker": True}},
        {"paths": ["ticker", 1]},
        {"paths": ["ticker", ""]},
        {"paths": ["ticker", "   "]},
        [],
    ],
)
def test_declared_paths_rejects_bad_shapes(manifest: Any) -> None:
    with pytest.raises(ValueError):
        declared_paths(manifest)


def test_probe_and_main_report_a_renamed_close_time_as_drift(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifests = copy_manifests(tmp_path)
    fixtures = tmp_path / "fixtures"
    record = json.loads((IDENTITY_FIXTURES / "kalshi_markets_200.json").read_bytes())["markets"][0]
    renamed = dict(record)
    renamed["close_time_v2"] = renamed.pop("close_time")
    write_captures(fixtures, [renamed], [])

    report = probe(fixtures, manifests)
    assert report["drift"] is True
    assert report["venues"]["kalshi"]["undeclared"] == ["close_time_v2"]
    assert "close_time" in report["venues"]["kalshi"]["declared_absent"]
    assert report["venues"]["polymarket"]["undeclared"] == []

    code = main(["--fixtures-dir", str(fixtures), "--manifests-dir", str(manifests)])
    captured = capsys.readouterr()
    assert code == 1
    assert captured.err == ""
    assert json.loads(captured.out) == report


def test_probe_and_main_accept_a_clean_capture_and_declared_absent_is_not_drift(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifests = copy_manifests(tmp_path)
    fixtures = tmp_path / "fixtures"
    kalshi_records = json.loads((IDENTITY_FIXTURES / "kalshi_markets_200.json").read_bytes())[
        "markets"
    ]
    write_captures(fixtures, kalshi_records, [])

    report = probe(fixtures, manifests)
    assert report["drift"] is False
    assert report["venues"]["kalshi"]["undeclared"] == []
    assert report["venues"]["polymarket"]["undeclared"] == []
    assert report["venues"]["kalshi"]["declared_absent"], "expected optional fields to be absent"
    assert report["venues"]["polymarket"]["declared_absent"], "placeholder has no declared fields"

    code = main(["--fixtures-dir", str(fixtures), "--manifests-dir", str(manifests)])
    captured = capsys.readouterr()
    assert code == 0
    assert captured.err == ""
    assert json.loads(captured.out) == report


@pytest.mark.parametrize("missing", ["manifest", "capture"])
def test_main_returns_one_and_a_one_line_error_when_a_file_is_missing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], missing: str
) -> None:
    manifests = tmp_path / "manifests"
    fixtures = tmp_path / "fixtures"
    manifests.mkdir()
    fixtures.mkdir()
    if missing == "capture":
        copy_manifests(tmp_path)
    else:
        write_captures(fixtures, [], [])

    code = main(["--fixtures-dir", str(fixtures), "--manifests-dir", str(manifests)])
    captured = capsys.readouterr()
    assert code == 1
    assert captured.out == ""
    lines = captured.err.strip().splitlines()
    assert len(lines) == 1, captured.err
    assert lines[0].startswith("contract probe failed: ")


def test_main_reports_an_invalid_manifest_as_a_one_line_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifests = tmp_path / "manifests"
    fixtures = tmp_path / "fixtures"
    manifests.mkdir()
    fixtures.mkdir()
    (manifests / "kalshi_market.json").write_text(
        json.dumps({"venue": "kalshi", "paths": "not-a-list"}), encoding="utf-8"
    )
    (manifests / "polymarket_market.json").write_bytes(
        (OPENAPI / "polymarket_market.json").read_bytes()
    )
    write_captures(fixtures, [], [])

    code = main(["--fixtures-dir", str(fixtures), "--manifests-dir", str(manifests)])
    captured = capsys.readouterr()
    assert code == 1
    assert captured.out == ""
    lines = captured.err.strip().splitlines()
    assert len(lines) == 1, captured.err
    assert "not a list" in lines[0]
