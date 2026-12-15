import json
import re
from pathlib import Path

FIXTURES = Path(__file__).parent / "fixtures"
PROVENANCE = FIXTURES / "_provenance.yaml"

RECORDED = {"gamma_markets_200.json", "gamma_events_200.json"}
KINDS = {"recorded", "doc-derived"}

ERROR_FIXTURES = {
    "gamma_offset_422.json",
    "clob_batch_get_400.json",
    "clob_prices_history_410.json",
    "polymarket_425_retry_after.json",
    "polymarket_429_no_retry_after.json",
}

SATISFIED_GAPS = (
    "Polymarket CLOB /book",
    "Polymarket CLOB /prices-history",
    "Polymarket Data /v2/resolutions",
)
OPEN_GAPS = (
    "Kalshi order book",
    "one Kalshi WS frame log",
    "one Polymarket WS frame log",
)


def parse_block(text: str, name: str) -> list[str]:
    lines = text.splitlines()
    start = lines.index(f"{name}:")
    body: list[str] = []
    for line in lines[start + 1 :]:
        if line and not line[0].isspace():
            break
        body.append(line)
    return body


def parse_items(text: str, block: str, opening: str) -> dict[str, dict[str, str]]:
    start = re.compile(rf"^  - {opening}: (\S+)$")
    key = re.compile(r"^    ([a-z_]+):(.*)$")
    items: dict[str, dict[str, str]] = {}
    current: dict[str, str] | None = None
    for line in parse_block(text, block):
        opening_line = start.match(line)
        if opening_line:
            current = items[opening_line.group(1)] = {}
            continue
        key_line = key.match(line)
        if key_line and current is not None:
            current[key_line.group(1)] = key_line.group(2).strip()
    return items


def flow_list(value: str) -> list[str]:
    assert value.startswith("[") and value.endswith("]"), value
    return [part.strip() for part in value[1:-1].split(",") if part.strip()]


def fixture_names() -> set[str]:
    return {path.name for path in FIXTURES.glob("*.json")}


def test_every_fixture_on_disk_is_listed_with_a_kind() -> None:
    on_disk = fixture_names()
    files = parse_items(PROVENANCE.read_text(), "files", "file")
    assert on_disk, "no fixtures found; the glob is wrong"
    assert not on_disk - files.keys(), (
        f"on disk but unlisted in _provenance.yaml: {sorted(on_disk - files.keys())}"
    )
    assert not files.keys() - on_disk, (
        f"listed in _provenance.yaml but not on disk: {sorted(files.keys() - on_disk)}"
    )
    unkinded = sorted(name for name, entry in files.items() if "kind" not in entry)
    assert not unkinded, f"listed without a kind: {unkinded}"
    unknown = sorted({entry["kind"] for entry in files.values()} - KINDS)
    assert not unknown, f"kinds outside {sorted(KINDS)}: {unknown}"


def test_only_the_two_real_captures_claim_recorded() -> None:
    files = parse_items(PROVENANCE.read_text(), "files", "file")
    recorded = {name for name, entry in files.items() if entry["kind"] == "recorded"}
    assert recorded == RECORDED, f"recorded is {sorted(recorded)}, expected {sorted(RECORDED)}"


def test_each_error_fixture_declares_the_status_its_body_carries() -> None:
    files = parse_items(PROVENANCE.read_text(), "files", "file")
    assert files.keys() >= ERROR_FIXTURES, sorted(ERROR_FIXTURES - files.keys())
    for name in sorted(ERROR_FIXTURES):
        body = json.loads((FIXTURES / name).read_text())
        assert files[name]["http_status"] == str(body["http_status"]), name


def test_the_satisfied_polymarket_gaps_are_no_longer_missing() -> None:
    missing = "\n".join(parse_block(PROVENANCE.read_text(), "missing"))
    for gap in SATISFIED_GAPS:
        assert gap not in missing, f"{gap!r} now exists but is still listed as missing"
    for gap in OPEN_GAPS:
        assert gap in missing, f"{gap!r} was dropped from missing:, and it still has no fixture"


def test_every_divergence_names_fixtures_that_exist() -> None:
    on_disk = fixture_names()
    divergences = parse_items(PROVENANCE.read_text(), "divergences", "id")
    assert divergences, "the divergences: section is empty or absent"
    for ident, entry in divergences.items():
        assert "fixtures" in entry, f"{ident} declares no fixtures, not even an empty list"
        named = set(flow_list(entry["fixtures"]))
        assert not named - on_disk, f"{ident} names files that are not on disk: {named - on_disk}"


def test_the_five_observations_survive() -> None:
    observed = parse_items(PROVENANCE.read_text(), "observations", "id")
    assert {f"OBS-{n}" for n in range(1, 6)} <= observed.keys(), sorted(observed)
