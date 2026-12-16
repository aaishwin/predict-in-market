import configparser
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
    pricing_init = shadow_project / "pme" / "pricing" / "__init__.py"
    pricing_init.write_text("from pme.venues.kalshi import *\n", encoding="utf-8")

    result = run_lint_imports(shadow_project)
    output = result.stdout + result.stderr

    assert result.returncode != 0, output
    assert "BROKEN" in output
    assert PRICING_CONTRACT in output
    assert f"{LAYERS_CONTRACT} KEPT" in output


def test_planted_matcher_import_in_ingest_breaks_the_contract(
    shadow_project: pathlib.Path,
) -> None:
    ingest_init = shadow_project / "pme" / "ingest" / "__init__.py"
    ingest_init.write_text("from pme.matcher import *\n", encoding="utf-8")

    result = run_lint_imports(shadow_project)
    output = result.stdout + result.stderr

    assert result.returncode != 0, output
    assert "BROKEN" in output
    assert f"{LAYERS_CONTRACT} BROKEN" in output


def test_planted_normalize_import_in_identity_breaks_the_contract(
    shadow_project: pathlib.Path,
) -> None:
    identity_init = shadow_project / "pme" / "identity" / "__init__.py"
    identity_init.write_text("from pme.normalize import *\n", encoding="utf-8")

    result = run_lint_imports(shadow_project)
    output = result.stdout + result.stderr

    assert result.returncode != 0, output
    assert "BROKEN" in output
    assert f"{LAYERS_CONTRACT} BROKEN" in output


def test_planted_ingest_import_in_normalize_breaks_the_contract(
    shadow_project: pathlib.Path,
) -> None:
    normalize_init = shadow_project / "pme" / "normalize" / "__init__.py"
    normalize_init.write_text("from pme.ingest import *\n", encoding="utf-8")

    result = run_lint_imports(shadow_project)
    output = result.stdout + result.stderr

    assert result.returncode != 0, output
    assert "BROKEN" in output
    assert f"{LAYERS_CONTRACT} BROKEN" in output


def test_downward_imports_in_normalize_keep_the_contract(shadow_project: pathlib.Path) -> None:
    normalize_init = shadow_project / "pme" / "normalize" / "__init__.py"
    normalize_init.write_text(
        "from pme.contracts import *\n"
        "from pme.platform import *\n"
        "from pme.venues.kalshi import *\n"
        "from pme.store import *\n"
        "from pme.bronze import *\n"
        "from pme.identity import *\n"
        "from pme.book import *\n",
        encoding="utf-8",
    )

    result = run_lint_imports(shadow_project)
    output = result.stdout + result.stderr

    assert result.returncode == 0, output
    assert f"{LAYERS_CONTRACT} KEPT" in output
    assert "BROKEN" not in output


def layers_contract() -> list[str]:
    parser = configparser.ConfigParser()
    parser.read(CONFIG, encoding="utf-8")
    raw = parser["importlinter:contract:layers"]["layers"]
    return [line.strip() for line in raw.splitlines() if line.strip()]


def test_normalize_sits_between_ingest_and_the_layer_below_it() -> None:
    layers = layers_contract()
    position = {
        name.strip(): index for index, layer in enumerate(layers) for name in layer.split("|")
    }

    assert "pme.normalize" in position, layers
    assert position["pme.ingest"] < position["pme.normalize"]
    for below in (
        "pme.identity",
        "pme.book",
        "pme.bronze",
        "pme.store",
        "pme.venues.kalshi",
        "pme.contracts",
        "pme.platform",
    ):
        assert position["pme.normalize"] < position[below], below


def test_every_source_module_appears_in_the_contract() -> None:
    modules = set(config_modules())
    directories = {
        path.relative_to(SRC_PME).as_posix().replace("/", ".")
        for path in SRC_PME.rglob("*")
        if path.is_dir() and "__pycache__" not in path.parts
    }
    expected = {f"pme.{directory}" for directory in directories} | {"pme"}

    assert not expected - modules, f"missing from .importlinter: {sorted(expected - modules)}"
