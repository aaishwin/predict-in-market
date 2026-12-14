import ast
import sys
from pathlib import Path
from typing import Any, get_args

import pytest
from pydantic import BaseModel

import pme.contracts as contracts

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
    "TickRange",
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


def test_every_exported_name_resolves() -> None:
    missing = [name for name in contracts.__all__ if not hasattr(contracts, name)]

    assert not missing, f"__all__ names that do not resolve: {missing}"
    for name in contracts.__all__:
        assert getattr(contracts, name) is not None, name


def test_no_duplicate_exports() -> None:
    exports = contracts.__all__

    assert len(exports) == len(set(exports))


def _pme_references(module: ast.Module) -> list[str]:
    found: list[str] = []
    for node in ast.walk(module):
        if isinstance(node, ast.ImportFrom):
            if node.level:
                continue
            target = node.module or ""
            if target == "pme" or target.startswith("pme."):
                found.append(f"line {node.lineno}: from {target} import ...")
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "pme" or alias.name.startswith("pme."):
                    found.append(f"line {node.lineno}: import {alias.name}")
    return found


def test_package_imports_nothing_from_pme() -> None:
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
    planted = ast.parse("from pme.store import market_version")
    relative = ast.parse("from .enums import Tier")

    assert _pme_references(planted) == ["line 1: from pme.store import ..."]
    assert _pme_references(relative) == []


def _annotations(annotation: Any) -> list[str]:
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
    assert any("float" in text for text in _annotations(float | None))
    assert any("float" in text for text in _annotations(dict[str, float]))
    assert not any("float" in text for text in _annotations(int | None))
    assert not any("float" in text for text in _annotations(dict[str, int]))


def test_every_model_named_by_the_contract_test_is_exported() -> None:
    for name in MODELS_WITHOUT_FLOAT:
        assert name in contracts.__all__, f"{name} is no longer exported"


def test_contracts_imports_only_the_standard_library_and_pydantic() -> None:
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
