"""Packaging invariants that a test can read off disk.

Three claims the audit made are static facts about the repository, so they are
checks over `pyproject.toml` and `src/` rather than runtime behaviour:

- `src/pme/py.typed` exists, so PEP 561 makes `pme` a typed distribution and a
  downstream checker reads its annotations instead of treating it as `Any`;
- `httpx` is a *test* dependency. It arrived as a runtime dependency of the API
  image only because `starlette.testclient` needed it, so the shipped container
  carried a client library it never imports;
- `[tool.ruff.lint.per-file-ignores]` is gone. A per-file ignore set is how a lint
  policy acquires exemptions nobody re-reads.

Reading the file, not importing the package: a `pyproject.toml` that only parses
in one tool is the defect these tests exist to catch.
"""

import tomllib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
PYPROJECT = REPO_ROOT / "pyproject.toml"
PY_TYPED = REPO_ROOT / "src" / "pme" / "py.typed"


def _table(*keys: str) -> dict[str, object]:
    """Walk `pyproject.toml` to a table, failing with the key path that is missing."""
    node: object = tomllib.loads(PYPROJECT.read_text())
    for key in keys:
        assert isinstance(node, dict), f"{'.'.join(keys)}: {key!r} is not under a table"
        assert key in node, f"pyproject.toml has no {'.'.join(keys)}"
        node = node[key]
    assert isinstance(node, dict), f"{'.'.join(keys)} is not a table"
    return node


def _entries(*keys: str) -> list[str]:
    node: object = tomllib.loads(PYPROJECT.read_text())
    for key in keys:
        assert isinstance(node, dict), f"{'.'.join(keys)}: {key!r} is not under a table"
        node = node[key]
    assert isinstance(node, list), f"{'.'.join(keys)} is not a requirement list"
    return [entry for entry in node if isinstance(entry, str)]


def _names(*keys: str) -> set[str]:
    """The distribution names of one requirement list: `"httpx>=0.28"` -> `"httpx"`."""
    return {
        entry.split(">")[0].split("=")[0].split("[")[0].strip().lower() for entry in _entries(*keys)
    }


def test_the_package_ships_a_py_typed_marker() -> None:
    """PEP 561: the marker is what makes the inline annotations visible at all."""
    assert PY_TYPED.is_file(), f"{PY_TYPED} is missing, so `pme` is Any to every checker"
    # PEP 561 reserves content in the marker for partial-stub declarations; a
    # package that is typed throughout ships it empty (a trailing newline is not
    # content).
    assert PY_TYPED.read_text().strip() == ""


def test_httpx_is_not_a_runtime_dependency() -> None:
    names = _names("project", "dependencies")

    assert "httpx" not in names, f"httpx still ships in the runtime image: {sorted(names)}"


def test_httpx_is_a_test_dependency() -> None:
    """Removed from runtime only if it is still installed for `starlette.testclient`."""
    names = _names("dependency-groups", "test")

    assert "httpx" in names, f"the test group lost httpx: {sorted(names)}"


def test_ruff_has_no_per_file_ignores() -> None:
    lint = _table("tool", "ruff", "lint")

    assert "per-file-ignores" not in lint, sorted(lint)


def test_no_test_module_carries_an_obsolete_import_untyped_ignore() -> None:
    """With `py.typed` present, an `import-untyped` ignore silences nothing.

    An unused ignore is worse than noise: it hides the next real untyped import
    that lands in the same statement.
    """
    needle = "type: ignore[" + "import-untyped]"  # split so this file does not match itself
    offenders = sorted(
        str(path.relative_to(REPO_ROOT))
        for path in (REPO_ROOT / "tests").rglob("*.py")
        if needle in path.read_text()
    )

    assert offenders == [], offenders
