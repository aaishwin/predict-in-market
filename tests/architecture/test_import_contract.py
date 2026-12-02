"""The module-boundary contract, proved in both directions (anchor line 514, Decision 7).

A shadow `pme` package tree is built in `tmp_path` and `lint-imports` runs there, so the
planted violation never touches `src/`. Both directions are asserted: a clean tree passes
and a violating tree fails, because a test that only proves failure also passes when the
config is broken the other way.
"""



import os
import pathlib
import re
import shutil
import subprocess
import sys

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
CONFIG = REPO_ROOT / ".importlinter"
SRC_PME = REPO_ROOT / "src" / "pme"
BINARY = pathlib.Path(sys.executable).with_name("lint-imports")

LAYERS_CONTRACT = "pme import layers"
PRICING_CONTRACT = "pricing imports contracts only"

# INI values are unquoted, so module names are matched as bare dotted tokens.
MODULE_PATTERN = re.compile(r"\bpme(?:\.\w+)*\b")

pytestmark = pytest.mark.skipif(
    not BINARY.exists(), reason=f"import-linter binary not found at {BINARY}"
)


def config_modules() -> list[str]:
    return sorted(set(MODULE_PATTERN.findall(CONFIG.read_text(encoding="utf-8"))))


def build_shadow_tree(root: pathlib.Path, modules: list[str]) -> None:
    for module in modules:
        package = root.joinpath(*module.split("."))
        package.mkdir(parents=True, exist_ok=True)
        (package / "__init__.py").touch()


def run_lint_imports(project: pathlib.Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [str(BINARY), "--no-cache", ".importlinter"],
        cwd=project,
        # Decision 7: the shadow tree reaches the importer through PYTHONPATH.
        env={**os.environ, "PYTHONPATH": str(project)},
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


@pytest.fixture
def shadow_project(tmp_path: pathlib.Path) -> pathlib.Path:
    modules = config_modules()
    assert "pme" in modules, f"no root package parsed from {CONFIG}"
    assert "pme.pricing" in modules, f"pme.pricing missing from the contract: {modules}"
    assert "pme.venues.kalshi" in modules, modules
    build_shadow_tree(tmp_path, modules)
    shutil.copyfile(CONFIG, tmp_path / ".importlinter")
    return tmp_path


def test_clean_tree_satisfies_every_contract(shadow_project: pathlib.Path) -> None:
    result = run_lint_imports(shadow_project)
    output = result.stdout + result.stderr

    assert result.returncode == 0, output
    assert LAYERS_CONTRACT in output
    assert PRICING_CONTRACT in output
    assert "BROKEN" not in output


def test_planted_venue_import_in_pricing_breaks_the_contract(
    shadow_project: pathlib.Path,
) -> None:
    # A downward import, so the layers contract allows it; only the forbidden contract
    # named in this test can catch it. That is why both contracts are asserted here.
    pricing_init = shadow_project / "pme" / "pricing" / "__init__.py"
    pricing_init.write_text("from pme.venues.kalshi import *\n", encoding="utf-8")

    result = run_lint_imports(shadow_project)
    output = result.stdout + result.stderr

    assert result.returncode != 0, output
    assert "BROKEN" in output
    assert PRICING_CONTRACT in output
    assert f"{LAYERS_CONTRACT} KEPT" in output


def test_every_source_module_appears_in_the_contract() -> None:
    """A new module that nobody adds to `.importlinter` would escape the contract."""
    modules = set(config_modules())
    directories = {
        path.relative_to(SRC_PME).as_posix().replace("/", ".")
        for path in SRC_PME.rglob("*")
        if path.is_dir() and "__pycache__" not in path.parts
    }
    expected = {f"pme.{directory}" for directory in directories} | {"pme"}

    assert not expected - modules, f"missing from .importlinter: {sorted(expected - modules)}"
