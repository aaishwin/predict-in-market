"""Provenance checks for the pinned OpenAPI manifests under fixtures/openapi.

Mirrors `tests/identity/test_provenance.py`: the YAML is parsed by line with no YAML
dependency, every manifest is listed with `kind: openapi-derived` and an https source,
and every listed manifest still matches its sha256.
"""

import hashlib
import re
from pathlib import Path

OPENAPI = Path(__file__).parent / "fixtures" / "openapi"
PROVENANCE = OPENAPI / "_provenance.yaml"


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
    return stripped.strip()


def parse_items(text: str, block: str, opening: str) -> dict[str, dict[str, str]]:
    start = re.compile(rf"^  - {opening}: (\S+)$")
    key = re.compile(r"^    ([a-z0-9_]+):(.*)$")
    items: dict[str, dict[str, str]] = {}
    current: dict[str, str] | None = None
    for line in parse_block(text, block):
        opening_line = start.match(line)
        if opening_line:
            current = items[unquote(opening_line.group(1))] = {}
            continue
        key_line = key.match(line)
        if key_line and current is not None:
            current[key_line.group(1)] = unquote(key_line.group(2))
    return items


def files() -> dict[str, dict[str, str]]:
    return parse_items(PROVENANCE.read_text(encoding="utf-8"), "files", "file")


def manifest_names() -> set[str]:
    return {path.name for path in OPENAPI.glob("*.json")}


def test_every_manifest_on_disk_is_listed_and_vice_versa() -> None:
    on_disk = manifest_names()
    listed = files()
    assert on_disk, "no manifests found; the glob is wrong"
    assert not on_disk - listed.keys(), (
        f"on disk but unlisted in _provenance.yaml: {sorted(on_disk - listed.keys())}"
    )
    assert not listed.keys() - on_disk, (
        f"listed in _provenance.yaml but not on disk: {sorted(listed.keys() - on_disk)}"
    )


def test_every_manifest_is_openapi_derived_from_https_with_matching_sha256() -> None:
    listed = files()
    for name, entry in sorted(listed.items()):
        assert entry.get("kind") == "openapi-derived", (
            f"{name} has kind {entry.get('kind')!r}, expected openapi-derived"
        )
        source = entry.get("source", "")
        assert source.startswith("https://"), f"{name} names source {source!r}, not https://"
        assert "sha256" in entry, f"{name} records no sha256"
        actual = hashlib.sha256((OPENAPI / name).read_bytes()).hexdigest()
        assert actual == entry["sha256"], (
            f"{name} bytes changed since provenance was recorded: "
            f"provenance {entry['sha256']}, on disk {actual}"
        )
