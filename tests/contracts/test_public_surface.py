"""The `pme.contracts` surface: a closed vocabulary that imports nothing above it.

Anchor line 568 and D-01: `contracts` sits on the lowest line of the layer
contract, so nothing inside the package may import another `pme` module. The
import graph is proved by parsing the package's own syntax tree rather than by
grepping text, because a grep cannot tell an import from a docstring.

The second rule is the money rule: no field annotation anywhere in the
vocabulary may be a `float`, since one float in a fee or a price is a wrong
ladder at every clip (anchor lines 330-347).
"""

import ast
import sys
from pathlib import Path
from typing import Any, get_args

import pytest
from pydantic import BaseModel

import pme.contracts as contracts  # type: ignore[import-untyped]

MODELS_WITHOUT_FLOAT = (
    "BookLevel",
    "BookView",
    "BookDelta",
    "Clip",
    "EdgeLadder",
    "PaperFill",
    "Rung",
    "Trade",
    "Resolution",
    "FeeSpec",
    "MarketVersion",
    "Outcome",
    "ClaimFields",
    "GateResult",
    "MatchEvidence",
    "Quantified",
    "Refusal",
)


def package_dir() -> Path:
    module_file = contracts.__file__
    assert module_file is not None, "pme.contracts resolved to a namespace package"
    return Path(module_file).parent


# --------------------------------------------------------------------------- #
# The export list
# --------------------------------------------------------------------------- #


def test_every_exported_name_resolves() -> None:
    """`__all__` is a promise, so a stale entry is a broken import for every consumer."""
    missing = [name for name in contracts.__all__ if not hasattr(contracts, name)]

    assert not missing, f"__all__ names that do not resolve: {missing}"
    for name in contracts.__all__:
        assert getattr(contracts, name) is not None, name


def test_no_duplicate_exports() -> None:
    exports = contracts.__all__

    assert len(exports) == len(set(exports))


# --------------------------------------------------------------------------- #
# The layer contract, proved from the package's own syntax tree
# --------------------------------------------------------------------------- #


def _pme_references(module: ast.Module) -> list[str]:
    """Every `pme.*` target named by an absolute import in this module."""
    found: list[str] = []
    for node in ast.walk(module):
        if isinstance(node, ast.ImportFrom):
            if node.level:
                continue  # a relative import stays inside the package by construction
            target = node.module or ""
            if target == "pme" or target.startswith("pme."):
                found.append(f"line {node.lineno}: from {target} import ...")
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "pme" or alias.name.startswith("pme."):
                    found.append(f"line {node.lineno}: import {alias.name}")
    return found


def test_package_imports_nothing_from_pme() -> None:
    """`contracts` is the lowest layer, so an upward import inverts the whole build."""
    offenders: dict[str, list[str]] = {}
    modules = sorted(package_dir().glob("*.py"))
    assert modules, f"no modules found under {package_dir()}"

    for path in modules:
        tree = ast.parse(path.read_text(), filename=str(path))
        references = _pme_references(tree)
        if references:
            offenders[path.name] = references

    assert not offenders, f"contracts modules importing pme.*: {offenders}"


def test_the_import_detector_fires_on_a_planted_violation() -> None:
    """A detector that cannot fail also passes on a clean package, which proves nothing."""
    planted = ast.parse("from pme.store import market_version")
    relative = ast.parse("from .enums import Tier")

    assert _pme_references(planted) == ["line 1: from pme.store import ..."]
    assert _pme_references(relative) == []


# --------------------------------------------------------------------------- #
# No float in any field annotation
# --------------------------------------------------------------------------- #


def _annotations(annotation: Any) -> list[str]:
    """The annotation and every type argument nested inside it, as text.

    `Optional[int]`, unions and `Annotated[int, Field(...)]` all hide their leaf
    types behind `get_args`, so a shallow `str(annotation)` check would miss a
    float wrapped in a union.
    """
    texts = [str(annotation), getattr(annotation, "__name__", "")]
    for argument in get_args(annotation):
        texts.extend(_annotations(argument))
    return texts


@pytest.mark.parametrize("model_name", MODELS_WITHOUT_FLOAT)
def test_no_float_field_annotation(model_name: str) -> None:
    model = getattr(contracts, model_name)
    assert isinstance(model, type) and issubclass(model, BaseModel), model_name
    assert model.model_fields, f"{model_name} declares no fields, so this proves nothing"

    offenders = [
        f"{model_name}.{field_name}: {field.annotation}"
        for field_name, field in model.model_fields.items()
        if any("float" in text for text in _annotations(field.annotation))
    ]

    assert not offenders, f"float in a money path: {offenders}"


def test_the_float_detector_sees_through_unions_and_generics() -> None:
    """`float | None` and `dict[str, float]` must be caught, not just a bare `float`."""
    assert any("float" in text for text in _annotations(float | None))
    assert any("float" in text for text in _annotations(dict[str, float]))
    assert not any("float" in text for text in _annotations(int | None))
    assert not any("float" in text for text in _annotations(dict[str, int]))


def test_every_model_named_by_the_contract_test_is_exported() -> None:
    """A renamed model must fail here rather than silently drop out of the float check."""
    for name in MODELS_WITHOUT_FLOAT:
        assert name in contracts.__all__, f"{name} is no longer exported"


def test_contracts_imports_only_the_standard_library_and_pydantic() -> None:
    """The lowest layer's third-party surface, so a new dependency is a visible decision."""
    allowed_third_party = {"pydantic"}
    offenders: dict[str, list[str]] = {}

    for path in sorted(package_dir().glob("*.py")):
        if path.name == "__init__.py":
            continue
        tree = ast.parse(path.read_text(), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                roots = [alias.name.split(".")[0] for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and not node.level:
                roots = [(node.module or "").split(".")[0]]
            else:
                continue
            for root in roots:
                if root in {"pme", "__future__"} or root in allowed_third_party:
                    continue
                if root in sys.stdlib_module_names:
                    continue
                offenders.setdefault(path.name, []).append(root)

    assert not offenders, f"unexpected third-party imports in contracts: {offenders}"
