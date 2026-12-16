"""Provenance checks for the Phase 9 identity fixtures.

Mirrors `tests/venues/polymarket/test_provenance.py`: `_provenance.yaml` is parsed by line with
no YAML dependency (the repo has none in `uv.lock`), so a fixture with no provenance, an unknown
kind, or a doc-derived file that drifted from its recorded source fails here.
"""

import hashlib
import json
import re
from pathlib import Path
from typing import Any

FIXTURES = Path(__file__).parent / "fixtures"
PROVENANCE = FIXTURES / "_provenance.yaml"

KINDS = {"recorded", "doc-derived"}

# The two 200-market samples: real venue bytes, never doc-derived.
SAMPLE_200 = {
    "kalshi_markets_200.json",
    "kalshi_events_200.json",
    "polymarket_markets_keyset_1.json",
    "polymarket_markets_keyset_2.json",
    "polymarket_events_keyset_200.json",
}

# Shapes the live venue did not serve on 2026-12-16. Each entry names its recorded source and
# the exact edit; a live capture of the same shape replaces the file.
DOC_DERIVED = {
    "polymarket_v2_market.json": "polymarket_v1_market.json",
    "polymarket_v2_null_clob_market.json": "polymarket_v2_market.json",
    "kalshi_scalar_market.json": "kalshi_poll1_markets.json",
    "kalshi_poll2_markets.json": "kalshi_poll1_markets.json",
}

CAPTURED_AT = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z")


def parse_block(text: str, name: str) -> list[str]:
    lines = text.splitlines()
    start = lines.index(f"{name}:")
    body: list[str] = []
    for line in lines[start + 1 :]:
        if line and not line[0].isspace():
            break
        body.append(line)
    return body


def unquote(value: str) -> str:
    stripped = value.strip()
    if stripped[:1] in {'"', "'"}:
        stripped = stripped[1:]
    if stripped[-1:] in {'"', "'"}:
        stripped = stripped[:-1]
    # A quoted URL continued with YAML's trailing backslash keeps only its first line here.
    if stripped.endswith("\\"):
        stripped = stripped[:-1]
    return stripped.strip()


def parse_items(text: str, block: str, opening: str) -> dict[str, dict[str, str]]:
    start = re.compile(rf"^  - {opening}: (\S+)$")
    key = re.compile(r"^    ([a-z0-9_]+):(.*)$")
    items: dict[str, dict[str, str]] = {}
    current: dict[str, str] | None = None
    last: str | None = None
    for line in parse_block(text, block):
        opening_line = start.match(line)
        if opening_line:
            current = items[unquote(opening_line.group(1))] = {}
            last = None
            continue
        key_line = key.match(line)
        if key_line and current is not None:
            name = key_line.group(1)
            current[name] = unquote(key_line.group(2))
            last = name
            continue
        # A folded block (`key: >-`) continues on lines indented past the key column.
        if current is not None and last is not None and line.startswith("      ") and line.strip():
            current[last] = f"{current[last]} {line.strip()}".strip()
    return items


def provenance_text() -> str:
    return PROVENANCE.read_text()


def files() -> dict[str, dict[str, str]]:
    return parse_items(provenance_text(), "files", "file")


def fixture_names() -> set[str]:
    return {path.name for path in FIXTURES.glob("*.json")}


def fixture_bytes(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def fixture_json(name: str) -> Any:
    return json.loads(fixture_bytes(name))


def test_every_fixture_on_disk_is_listed_with_a_kind_and_vice_versa() -> None:
    on_disk = fixture_names()
    listed = files()
    assert on_disk, "no fixtures found; the glob is wrong"
    assert not on_disk - listed.keys(), (
        f"on disk but unlisted in _provenance.yaml: {sorted(on_disk - listed.keys())}"
    )
    assert not listed.keys() - on_disk, (
        f"listed in _provenance.yaml but not on disk: {sorted(listed.keys() - on_disk)}"
    )
    unkinded = sorted(name for name, entry in listed.items() if "kind" not in entry)
    assert not unkinded, f"listed without a kind: {unkinded}"
    unknown = sorted({entry["kind"] for entry in listed.values()} - KINDS)
    assert not unknown, f"kinds outside {sorted(KINDS)}: {unknown}"


def test_the_two_200_market_samples_are_recorded() -> None:
    listed = files()
    missing = sorted(SAMPLE_200 - listed.keys())
    assert not missing, f"missing sample fixtures: {missing}"
    not_recorded = sorted(name for name in SAMPLE_200 if listed[name]["kind"] != "recorded")
    assert not not_recorded, f"the 200-market samples must be recorded: {not_recorded}"


def test_every_recorded_entry_declares_endpoint_status_and_capture_time() -> None:
    listed = files()
    recorded = {name for name, entry in listed.items() if entry["kind"] == "recorded"}
    assert recorded, "no recorded fixture is listed"
    for name in sorted(recorded):
        entry = listed[name]
        for field in ("endpoint", "http_status", "captured_at"):
            assert entry.get(field), f"{name} is recorded but declares no {field}"
        assert entry["http_status"] == "200", f"{name} recorded status {entry['http_status']}"
        assert CAPTURED_AT.match(entry["captured_at"]), (
            f"{name} captured_at {entry['captured_at']!r} is not an ISO UTC timestamp"
        )
        if not entry["endpoint"].startswith("https://"):
            # A constructed envelope must say so in its note, so nobody reads it as a live page.
            note = entry.get("note", "").upper()
            assert "ASSEMBLED" in note or "WRAPPED" in note, (
                f"{name} has no captured URL and its note does not say it was assembled: "
                f"endpoint={entry['endpoint']!r} note={entry.get('note', '')!r}"
            )


def test_only_the_shapes_the_venue_could_not_serve_are_doc_derived() -> None:
    listed = files()
    doc_derived = {name for name, entry in listed.items() if entry["kind"] == "doc-derived"}
    assert doc_derived == set(DOC_DERIVED), (
        f"doc-derived is {sorted(doc_derived)}, expected {sorted(DOC_DERIVED)}"
    )
    for name in sorted(doc_derived):
        entry = listed[name]
        assert entry.get("source") == DOC_DERIVED[name], (
            f"{name} names source {entry.get('source')!r}, expected {DOC_DERIVED[name]!r}"
        )
        assert DOC_DERIVED[name] in fixture_names(), f"{name} names a source that is not on disk"
        assert "DOC-DERIVED" in entry.get("note", "").upper(), (
            f"{name} is doc-derived and its note does not say so"
        )
    probe = parse_items(provenance_text(), "probe_findings", "id")
    assert probe, "the probe_findings section is empty or absent"


def test_each_doc_derived_file_differs_from_its_source_only_as_documented() -> None:
    v1 = fixture_json("polymarket_v1_market.json")["markets"][0]
    v2 = fixture_json("polymarket_v2_market.json")["markets"][0]
    assert {key for key in v1 if v1[key] != v2.get(key)} == {"version"}
    assert v2["version"] == "v2"
    assert v1["version"] == "v1"

    v2_null = fixture_json("polymarket_v2_null_clob_market.json")["markets"][0]
    assert {key for key in v2 if v2[key] != v2_null.get(key)} == {"clobTokenIds"}
    assert v2_null["clobTokenIds"] is None

    poll1 = fixture_json("kalshi_poll1_markets.json")["markets"]
    scalar = fixture_json("kalshi_scalar_market.json")["markets"][0]
    assert {key for key in poll1[0] if poll1[0][key] != scalar.get(key)} == {"market_type"}
    assert scalar["market_type"] == "scalar"
    assert poll1[0]["market_type"] == "binary"

    poll2 = fixture_json("kalshi_poll2_markets.json")["markets"]
    assert poll2 == poll1[:1], "poll 2 must be the poll 1 page with one member market removed"


def test_every_recorded_file_still_matches_its_recorded_digest() -> None:
    listed = files()
    recorded = sorted(name for name, entry in listed.items() if entry["kind"] == "recorded")
    assert recorded, "no recorded fixture is listed"
    for name in recorded:
        entry = listed[name]
        assert "sha256" in entry, f"{name} records no sha256"
        actual = hashlib.sha256(fixture_bytes(name)).hexdigest()
        assert actual == entry["sha256"], (
            f"{name} bytes changed since the capture was recorded: "
            f"provenance {entry['sha256']}, on disk {actual}. A recorded fixture must never be "
            f"hand-edited; re-capture it or mark it doc-derived with the edit named"
        )


def test_both_200_market_samples_hold_200_distinct_markets_with_their_events() -> None:
    kalshi = fixture_json("kalshi_markets_200.json")["markets"]
    kalshi_event_items = fixture_json("kalshi_events_200.json")["events"]
    kalshi_events = {event["event_ticker"] for event in kalshi_event_items}
    kalshi_tickers = {market["ticker"] for market in kalshi}
    assert len(kalshi) == 200, f"kalshi sample holds {len(kalshi)} markets"
    assert len(kalshi_tickers) == 200, "the kalshi sample repeats a ticker"
    assert all(market["market_type"] == "binary" for market in kalshi)
    assert all(market["status"] == "active" for market in kalshi)
    assert not [m for m in kalshi if m.get("mve_collection_ticker")], "combo market in the sample"
    unknown = sorted({market["event_ticker"] for market in kalshi} - kalshi_events)
    assert not unknown, f"sampled markets whose event is not in the events frame: {unknown}"

    pages = [
        fixture_json("polymarket_markets_keyset_1.json")["markets"],
        fixture_json("polymarket_markets_keyset_2.json")["markets"],
    ]
    polymarket_ids = [market["id"] for page in pages for market in page]
    events = fixture_json("polymarket_events_keyset_200.json")["events"]
    owners: dict[str, list[str]] = {}
    for event in events:
        for member in event.get("markets") or []:
            owners.setdefault(str(member["id"]), []).append(str(event["id"]))
    assert len(pages[0]) == len(pages[1]) == 100
    assert len(set(polymarket_ids)) == 200, "the polymarket sample repeats a market id"
    assert all(market["version"] == "v1" for page in pages for market in page)
    unlisted = [market_id for market_id in polymarket_ids if market_id not in owners]
    assert not unlisted, f"sampled markets no captured event lists: {unlisted}"
    shared = sorted(market_id for market_id in polymarket_ids if len(owners[market_id]) > 1)
    assert not shared, f"sampled markets listed by two captured events: {shared}"


def test_the_capture_script_that_made_the_recorded_bytes_is_on_disk() -> None:
    text = provenance_text()
    assert "captured_by: tests/identity/fixtures/_capture.py" in text
    assert (FIXTURES / "_capture.py").is_file(), (
        "_provenance.yaml names a capture tool that is gone"
    )
