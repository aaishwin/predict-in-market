"""Provenance checks for the Phase 10 normalize fixtures.

`_provenance.yaml` is parsed by line, with no YAML dependency: every fixture on disk is
listed and vice versa, every entry has a known kind, every doc-derived entry names a
recorded source that exists on disk, and every listed file still matches its sha256.
The checks do not pin the exact set of files, so later captures can append entries.
"""

import hashlib
import re
from pathlib import Path
from typing import Any

FIXTURES = Path(__file__).parent / "fixtures"
PROVENANCE = FIXTURES / "_provenance.yaml"
REPO_ROOT = Path(__file__).resolve().parents[2]

KINDS = {"recorded", "doc-derived"}


def parse_block(text: str, name: str) -> list[str]:
    lines = text.splitlines()
    start = lines.index(f"{name}:")
    body: list[str] = []
    for line in lines[start + 1 :]:
        if line.lstrip().startswith("#"):
            continue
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
        if current is not None and last is not None and line.startswith("      ") and line.strip():
            current[last] = f"{current[last]} {line.strip()}".strip()
    return items


def scalar(text: str, name: str) -> str:
    for line in text.splitlines():
        if line.startswith(f"{name}:"):
            return unquote(line.split(":", 1)[1])
    raise AssertionError(f"{name} is absent from _provenance.yaml")


def provenance_text() -> str:
    return PROVENANCE.read_text(encoding="utf-8")


def files() -> dict[str, dict[str, str]]:
    return parse_items(provenance_text(), "files", "file")


def fixture_names() -> set[str]:
    return {path.name for path in FIXTURES.glob("*.json")}


def fixture_bytes(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def source_candidates(source: str) -> list[Path]:
    path_part = unquote(source.split("#", 1)[0])
    path_part = re.sub(r"\[[^\]]*\]$", "", path_part)
    candidate = Path(path_part)
    if candidate.is_absolute():
        return [candidate]
    return [
        REPO_ROOT / candidate,
        FIXTURES / candidate,
        REPO_ROOT / "tests" / "identity" / "fixtures" / candidate,
    ]


def source_exists(source: str) -> bool:
    return any(path.is_file() for path in source_candidates(source))


def test_the_provenance_header_names_the_schema_and_fixture_directory() -> None:
    text = provenance_text()
    assert scalar(text, "schema_version") == "1"
    assert scalar(text, "fixture_dir") == "tests/normalize/fixtures"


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


def test_every_entry_declares_a_note() -> None:
    listed = files()
    missing = sorted(name for name, entry in listed.items() if not entry.get("note", "").strip())
    assert not missing, f"listed without a note: {missing}"


def test_every_doc_derived_entry_names_a_source_that_exists_on_disk() -> None:
    listed = files()
    for name, entry in sorted(listed.items()):
        if entry["kind"] != "doc-derived":
            continue
        source = entry.get("source")
        assert source, f"{name} is doc-derived and declares no source"
        assert source_exists(source), f"{name} names source {source!r}, which is not on disk"
        assert "DOC-DERIVED" in entry.get("note", "").upper(), (
            f"{name} is doc-derived and its note does not say so"
        )


def test_every_listed_file_still_matches_its_digest() -> None:
    listed = files()
    for name, entry in sorted(listed.items()):
        assert "sha256" in entry, f"{name} records no sha256"
        actual = hashlib.sha256(fixture_bytes(name)).hexdigest()
        assert actual == entry["sha256"], (
            f"{name} bytes changed since provenance was recorded: "
            f"provenance {entry['sha256']}, on disk {actual}"
        )


def test_parse_items_ignores_subdirectories_and_comments() -> None:
    listed: dict[str, Any] = files()
    assert "openapi" not in listed
    assert all("/" not in name for name in listed)
