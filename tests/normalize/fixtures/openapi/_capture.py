"""Re-derive the pinned OpenAPI manifests in this directory (Phase 10 task 7).

Fetches the two live OpenAPI documents, extracts the top-level property names of each
venue's Market schema, and writes `kalshi_market.json`, `polymarket_market.json` and
`_provenance.yaml`. Not a test and not collected by pytest: it is kept so a reader can
re-derive every manifest byte. Standard library only; the Kalshi YAML is scanned by line
because the repo has no YAML library.

    uv run python tests/normalize/fixtures/openapi/_capture.py
"""

import hashlib
import json
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

DIRECTORY = Path(__file__).parent
KALSHI_URL = "https://docs.kalshi.com/openapi.yaml"
POLYMARKET_URL = "https://gamma-api.polymarket.com/openapi.json"
SCHEMA = "components.schemas.Market"

KALSHI_EXPECTED = frozenset({"ticker", "close_time", "status", "price_ranges", "strike_type"})
POLYMARKET_EXPECTED = frozenset(
    {
        "id",
        "closed",
        "outcomes",
        "outcomePrices",
        "clobTokenIds",
        "orderMinSize",
        "orderPriceMinTickSize",
    }
)

KALSHI_STEPS = ("components:", "  schemas:", "    Market:", "      properties:")


def fetch(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": "pme-qa-capture/1.0"})
    with urllib.request.urlopen(request, timeout=90) as response:
        status = response.status
        body: bytes = response.read()
    if status != 200:
        raise SystemExit(f"{url}: HTTP {status}")
    return body


def kalshi_market_properties(text: str) -> list[str]:
    """Top-level property names of the Kalshi `Market` schema, scanned by line."""
    step = 0
    names: list[str] = []
    collecting = False
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if not collecting:
            if step < len(KALSHI_STEPS) and line.rstrip() == KALSHI_STEPS[step]:
                step += 1
                collecting = step == len(KALSHI_STEPS)
            continue
        indent = len(line) - len(line.lstrip(" "))
        if indent <= 6:
            break
        if indent == 8 and stripped.endswith(":"):
            names.append(stripped[:-1].strip())
    if not collecting:
        raise SystemExit(f"{KALSHI_URL}: {' -> '.join(KALSHI_STEPS)} not found")
    return names


def polymarket_market_properties(text: str) -> list[str]:
    """Top-level property names of the Polymarket `Market` schema."""
    document = json.loads(text)
    properties = document["components"]["schemas"]["Market"]["properties"]
    if not isinstance(properties, dict):
        raise SystemExit(f"{POLYMARKET_URL}: components.schemas.Market.properties is not an object")
    return [str(name) for name in properties]


def require_expected(venue: str, names: list[str], expected: frozenset[str]) -> None:
    missing = sorted(expected - set(names))
    if missing:
        raise SystemExit(f"{venue}: OpenAPI Market properties missing {missing}")


def write_manifest(venue: str, source: str, paths: list[str], captured_at: str) -> dict[str, str]:
    manifest = {
        "venue": venue,
        "schema": SCHEMA,
        "source": source,
        "captured_at": captured_at,
        "paths": sorted(paths),
    }
    body = (json.dumps(manifest, indent=2) + "\n").encode("utf-8")
    name = f"{venue}_market.json"
    (DIRECTORY / name).write_bytes(body)
    digest = hashlib.sha256(body).hexdigest()
    print(f"  {name}: {len(paths)} paths sha256:{digest}")
    return {
        "file": name,
        "source": source,
        "schema": SCHEMA,
        "captured_at": captured_at,
        "sha256": digest,
    }


def provenance(entries: list[dict[str, str]], captured_at: str) -> str:
    lines = [
        "---",
        "# Provenance for the Phase 10 contract-probe OpenAPI manifests here.",
        "#",
        "# Why this file exists: the contract probe pins the market field set each",
        "# venue documents, so a drift report is only as good as the manifest it",
        "# diffs against. Every entry names the exact OpenAPI document URL, the",
        "# schema component and the manifest's sha256; `_capture.py` re-derives",
        "# each list from the live document. Values stay on one line because the",
        "# repo parses provenance by line (no YAML library). `kind: openapi-derived`",
        "# means the manifest lists the top-level property names of the named",
        "# schema component; nested properties are out of scope.",
        "",
        "schema_version: 1",
        "fixture_dir: tests/normalize/fixtures/openapi",
        "captured_by: tests/normalize/fixtures/openapi/_capture.py",
        f'captured_at: "{captured_at}"',
        "captured_hosts:",
        "  - docs.kalshi.com",
        "  - gamma-api.polymarket.com",
        "",
        "files:",
    ]
    for entry in entries:
        lines += [
            "",
            f"  - file: {entry['file']}",
            "    kind: openapi-derived",
            f"    source: {entry['source']}",
            f"    schema: {entry['schema']}",
            f'    captured_at: "{entry["captured_at"]}"',
            f"    sha256: {entry['sha256']}",
            "    note: OpenAPI Market top-level property names only, from the pinned schema",
        ]
    return "\n".join(lines) + "\n"


def main() -> None:
    captured_at = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"captured_at_utc = {captured_at}")
    kalshi_names = kalshi_market_properties(fetch(KALSHI_URL).decode("utf-8"))
    require_expected("kalshi", kalshi_names, KALSHI_EXPECTED)
    polymarket_names = polymarket_market_properties(fetch(POLYMARKET_URL).decode("utf-8"))
    require_expected("polymarket", polymarket_names, POLYMARKET_EXPECTED)
    entries = [
        write_manifest("kalshi", KALSHI_URL, kalshi_names, captured_at),
        write_manifest("polymarket", POLYMARKET_URL, polymarket_names, captured_at),
    ]
    provenance_text = provenance(entries, captured_at)
    (DIRECTORY / "_provenance.yaml").write_text(provenance_text, encoding="utf-8")
    print(f"  _provenance.yaml: {len(provenance_text)} bytes")


if __name__ == "__main__":
    main()
