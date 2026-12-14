"""Packaging invariants that a test can read off disk.

Three claims the audit made are static facts about the repository, so they are
checks over `pyproject.toml` and `src/` rather than runtime behaviour:

- `src/pme/py.typed` exists, so PEP 561 makes `pme` a typed distribution and a
  downstream checker reads its annotations instead of treating it as `Any`;
- `httpx` is a *runtime* dependency, and is declared exactly once. `pme.platform.http`
  owns the process-wide `AsyncClient` both venue packages share, so the shipped image
  imports it, and a copy left behind in the test group would hide which list supplies
  it. The dependency only earns its place while the factory keeps the two policies it
  exists for: `follow_redirects=False` and a reachable response-size cap;
- `[tool.ruff.lint.per-file-ignores]` is gone. A per-file ignore set is how a lint
  policy acquires exemptions nobody re-reads.

Reading the file, not importing the package: a `pyproject.toml` that only parses
in one tool is the defect these tests exist to catch. The one exception imports
`pme.platform.http` for the cap's value, which creates no client at import.
"""

import ast
import inspect
import re
import tomllib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
PYPROJECT = REPO_ROOT / "pyproject.toml"
PY_TYPED = REPO_ROOT / "src" / "pme" / "py.typed"
HTTP_MODULE = REPO_ROOT / "src" / "pme" / "platform" / "http.py"

_LOWER_BOUND = re.compile(
    r"^([A-Za-z0-9][A-Za-z0-9._-]*)\s*"  # distribution name
    r"(?:\[[^\]]*\])?\s*>=\s*([0-9]+(?:\.[0-9]+)*)"  # optional extra, then a `>=` pin
)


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


def _lower_bounds(*keys: str) -> dict[str, tuple[int, ...]]:
    """The `>=` lower bound of every requirement that has one: `"httpx>=0.28"` -> `(0, 28)`."""
    bounds: dict[str, tuple[int, ...]] = {}
    for entry in _entries(*keys):
        match = _LOWER_BOUND.match(entry)
        if match is not None:
            bounds[match[1].lower()] = tuple(int(part) for part in match[2].split("."))
    return bounds


def test_httpx_is_a_runtime_dependency() -> None:
    """`pme.platform.http` is runtime code, so the client library ships with it."""
    assert "httpx" in _names("project", "dependencies"), sorted(_names("project", "dependencies"))

    bound = _lower_bounds("project", "dependencies").get("httpx")
    assert bound is not None, "httpx has no `>=` lower bound, so the floor is unpinned"
    assert bound >= (0, 28), f"httpx lower bound {bound} is below (0, 28)"


def test_httpx_is_declared_once() -> None:
    """A copy left in the test group hides which list actually installs the library."""
    runtime = _names("project", "dependencies")
    test = _names("dependency-groups", "test")

    assert "httpx" in runtime, sorted(runtime)
    assert "httpx" not in test, f"the test group still lists httpx: {sorted(test)}"


def _dotted(node: ast.expr) -> str:
    """The dotted name of an attribute chain: `httpx.AsyncClient`."""
    if isinstance(node, ast.Attribute):
        return f"{_dotted(node.value)}.{node.attr}"
    return node.id if isinstance(node, ast.Name) else ""


def test_the_shared_client_does_not_follow_redirects() -> None:
    """A followed 302 carries a signed request to a host that never validated it."""
    tree = ast.parse(HTTP_MODULE.read_text())
    calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and _dotted(node.func) == "httpx.AsyncClient"
    ]
    assert calls, f"{HTTP_MODULE} constructs no httpx.AsyncClient"

    for call in calls:
        passed = [keyword.value for keyword in call.keywords if keyword.arg == "follow_redirects"]
        assert len(passed) == 1, f"{_dotted(call.func)} must pass follow_redirects explicitly"
        assert isinstance(passed[0], ast.Constant) and passed[0].value is False, (
            f"follow_redirects must be the literal False, got {ast.unparse(passed[0])}"
        )


def test_the_body_reader_defaults_to_the_size_cap() -> None:
    """A cap no read inherits is not a cap, so the default must be the constant."""
    from pme.platform import http  # creates no client at import, so no socket opens

    cap = http.MAX_RESPONSE_BYTES
    assert isinstance(cap, int) and cap > 0, cap

    max_bytes = inspect.signature(http.read_capped).parameters.get("max_bytes")
    assert max_bytes is not None, "read_capped has no max_bytes argument"
    assert max_bytes.default == cap, f"read_capped defaults to {max_bytes.default}, not {cap}"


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
