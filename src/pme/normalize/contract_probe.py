"""Contract probe: diff recorded market payload keys against the pinned OpenAPI manifests.

Pure functions except `probe` and `main`, which read fixture files. The manifests pin the
top-level property names of each venue's `components.schemas.Market` schema only; walking
nested properties is out of scope because the live payloads omit many optional nested
fields, so only the market record's own field set is pinned.

`drift` is true when a venue has an observed field the pinned contract does not declare.
`declared_absent` is reported but does not by itself set drift, because optional OpenAPI
properties are often absent from live payloads.
"""

import argparse
import json
import sys
from collections.abc import Iterable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from pathlib import Path
from typing import Any

DEFAULT_FIXTURES = Path(__file__).resolve().parents[3] / "tests" / "normalize" / "fixtures"
DEFAULT_MANIFESTS = DEFAULT_FIXTURES / "openapi"
CAPTURE_FILES: Mapping[str, str] = {
    "kalshi": "kalshi_markets_top500.json",
    "polymarket": "polymarket_markets_top500.json",
}


def key_paths(record: Mapping[str, Any]) -> set[str]:
    """Top-level property names of one market record."""
    return set(record)


def observed_paths(records: Iterable[Mapping[str, Any]]) -> set[str]:
    """Union of key_paths over the records."""
    return {key for record in records for key in key_paths(record)}


def declared_paths(manifest: Mapping[str, Any]) -> set[str]:
    """The manifest's pinned paths; ValueError if `paths` is not a list of non-empty strings."""
    if not isinstance(manifest, Mapping):
        raise ValueError(f"manifest is a {type(manifest).__name__}, not a mapping")
    paths = manifest.get("paths")
    if not isinstance(paths, list):
        raise ValueError(f"paths is a {type(paths).__name__}, not a list")
    declared: set[str] = set()
    for index, entry in enumerate(paths):
        if not isinstance(entry, str) or not entry.strip():
            raise ValueError(f"paths[{index}] is {entry!r}, not a non-empty string")
        declared.add(entry)
    return declared


def diff_paths(observed: AbstractSet[str], declared: AbstractSet[str]) -> dict[str, list[str]]:
    """Sorted field names observed but undeclared, and declared but absent from every record."""
    return {
        "undeclared": sorted(observed - declared),
        "declared_absent": sorted(declared - observed),
    }


def read_json_object(path: Path, what: str) -> Mapping[str, Any]:
    """Parse one JSON object file; ValueError names the path and the reason."""
    try:
        payload: object = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"{path}: {what} is not valid JSON ({exc.msg})") from exc
    except UnicodeDecodeError as exc:
        raise ValueError(f"{path}: {what} is not UTF-8 ({exc.reason})") from exc
    if not isinstance(payload, Mapping):
        raise ValueError(f"{path}: {what} is a {type(payload).__name__}, not a JSON object")
    return payload


def read_manifest(path: Path, venue: str) -> set[str]:
    """Read one pinned manifest for `venue`, validate its shape and return its paths."""
    manifest = read_json_object(path, "manifest")
    if "venue" in manifest and manifest["venue"] != venue:
        raise ValueError(f"{path}: venue is {manifest['venue']!r}, expected {venue!r}")
    try:
        return declared_paths(manifest)
    except ValueError as exc:
        raise ValueError(f"{path}: {exc}") from exc


def read_capture(path: Path) -> list[Mapping[str, Any]]:
    """Read one capture page and keep its object entries."""
    page = read_json_object(path, "capture")
    markets = page.get("markets")
    if not isinstance(markets, list):
        raise ValueError(f"{path}: markets is a {type(markets).__name__}, not a list")
    return [record for record in markets if isinstance(record, Mapping)]


def probe(
    fixtures_dir: Path = DEFAULT_FIXTURES, manifests_dir: Path = DEFAULT_MANIFESTS
) -> dict[str, Any]:
    """Walk the recorded capture pages and diff them against the pinned manifests."""
    venues: dict[str, dict[str, list[str]]] = {}
    for venue, capture_file in CAPTURE_FILES.items():
        declared = read_manifest(manifests_dir / f"{venue}_market.json", venue)
        records = read_capture(fixtures_dir / capture_file)
        venues[venue] = diff_paths(observed_paths(records), declared)
    return {
        "venues": venues,
        "drift": any(report["undeclared"] for report in venues.values()),
    }


def main(argv: Sequence[str] | None = None) -> int:
    """Print the JSON report (indent=2, sort_keys=True); return 1 on drift, else 0."""
    parser = argparse.ArgumentParser(description="Diff recorded market payloads against manifests.")
    parser.add_argument("--fixtures-dir", type=Path, default=DEFAULT_FIXTURES)
    parser.add_argument("--manifests-dir", type=Path, default=DEFAULT_MANIFESTS)
    args = parser.parse_args(argv)
    try:
        report = probe(args.fixtures_dir, args.manifests_dir)
    except (OSError, ValueError) as exc:
        print(f"contract probe failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2, sort_keys=True))
    return 1 if report["drift"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
