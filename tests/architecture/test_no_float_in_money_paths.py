"""The money rule as an AST scan: integer micros, never float (anchor lines 124-128).

Decision 2 states the rule: ``price_micros BIGINT`` on [0, 1_000_000], ``Decimal`` at parse,
``Fraction`` for fee division, never float. A review cannot hold that line across every
later phase, so the scan walks ``pme.contracts`` and ``pme.pricing`` and names each offender
as ``path:line: kind``.

Both directions are proved, following ``test_import_contract.py``: a planted module that
violates all four kinds must be caught, and a planted clean module must produce nothing. The
real-tree assertion alone is worthless, because a scan that always returns ``[]`` passes it.
"""

import ast
import pathlib
import typing

import pydantic

import pme.contracts as contracts  # type: ignore[import-untyped]

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
SRC_PME = REPO_ROOT / "src" / "pme"
MONEY_PACKAGES = ("contracts", "pricing")

# Anchor line 128 allows `Fraction` for fee division and nowhere else.
FRACTION_ALLOWED = SRC_PME / "pricing" / "fees.py"

FLOAT_LITERAL = "float-literal"
FLOAT_ANNOTATION = "float-annotation"
FLOAT_CALL = "float-call"
FRACTION_REFERENCE = "fraction-reference"


def _is_bare_float(annotation: ast.expr | None) -> bool:
    """True only for the bare name `float`, not a union that happens to contain it."""
    return isinstance(annotation, ast.Name) and annotation.id == "float"


def _references_fraction(node: ast.AST) -> bool:
    """Any binding or use of `Fraction`, including an unused import."""
    if isinstance(node, ast.Name):
        return node.id == "Fraction"
    if isinstance(node, ast.Attribute):
        return node.attr == "Fraction"
    if isinstance(node, ast.ImportFrom):
        return node.module == "fractions"
    if isinstance(node, ast.Import):
        return any(alias.name.split(".")[0] == "fractions" for alias in node.names)
    return False


FRACTION_NODES = (ast.Name, ast.Attribute, ast.ImportFrom, ast.Import)


def scan_money_paths(root: pathlib.Path) -> list[str]:
    """Every float or `Fraction` violation under `root`, as `path:lineno: kind`.

    Takes the root as an argument so the planted-module tests can point it at `tmp_path`.
    """
    violations: list[str] = []
    for path in sorted(root.rglob("*.py")):
        if "__pycache__" in path.parts:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        # Both sides resolved: a symlinked checkout must not turn the exemption off.
        fraction_allowed = path.resolve() == FRACTION_ALLOWED.resolve()
        found: list[tuple[int, str]] = []

        for node in ast.walk(tree):
            if isinstance(node, ast.Constant):
                # `bool` is an `int` subclass and never a float; a docstring is a `str`
                # constant, so prose numbers in it are not literals.
                if isinstance(node.value, float) and not isinstance(node.value, bool):
                    found.append((node.lineno, FLOAT_LITERAL))
            elif isinstance(node, (ast.AnnAssign, ast.arg)):
                if _is_bare_float(node.annotation):
                    found.append((node.lineno, FLOAT_ANNOTATION))
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if _is_bare_float(node.returns):
                    found.append((node.lineno, FLOAT_ANNOTATION))
            elif isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name) and node.func.id == "float":
                    found.append((node.lineno, FLOAT_CALL))
            elif (
                not fraction_allowed
                and isinstance(node, FRACTION_NODES)
                and _references_fraction(node)
            ):
                found.append((node.lineno, FRACTION_REFERENCE))

        violations.extend(f"{path}:{lineno}: {kind}" for lineno, kind in found)
    return violations


def _annotation_mentions_float(annotation: object) -> bool:
    """True when `float` appears anywhere in the annotation, at any nesting depth."""
    if annotation is float or getattr(annotation, "__name__", None) == "float":
        return True
    if "float" in str(annotation):
        return True
    return any(_annotation_mentions_float(arg) for arg in typing.get_args(annotation))


def test_no_float_in_money_paths() -> None:
    roots = [SRC_PME / package for package in MONEY_PACKAGES]
    for root in roots:
        # A missing or empty root would make the scan below vacuously pass.
        assert root.is_dir(), f"money package is missing: {root}"
        assert list(root.rglob("*.py")), f"no modules to scan under {root}"

    violations = [item for root in roots for item in scan_money_paths(root)]
    offenders = "\n".join(violations)

    assert not violations, f"float or Fraction on a money path (anchor lines 124-128):\n{offenders}"


def test_planted_float_module_is_detected(tmp_path: pathlib.Path) -> None:
    package = tmp_path / "planted"
    package.mkdir()
    (package / "__init__.py").touch()
    (package / "money.py").write_text(
        "from fractions import Fraction\n\nx: float = 1.5\ny = float('1')\nz = Fraction(1, 3)\n",
        encoding="utf-8",
    )

    violations = scan_money_paths(tmp_path)
    found = "\n".join(violations)

    for kind in (FLOAT_LITERAL, FLOAT_ANNOTATION, FLOAT_CALL, FRACTION_REFERENCE):
        assert kind in found, f"{kind} was not detected by the scan:\n{found}"
    # `x: float = 1.5` is two violations (annotation and literal) on one line.
    assert len(violations) == 5, f"expected 5 violations, got {len(violations)}:\n{found}"


def test_planted_clean_module_passes(tmp_path: pathlib.Path) -> None:
    package = tmp_path / "clean"
    package.mkdir()
    (package / "__init__.py").touch()
    (package / "money.py").write_text(
        '"""A clean money module. Prose may say float and write 1.5; neither is a literal."""\n'
        "\n"
        "from decimal import Decimal\n"
        "\n"
        "rate: Decimal = Decimal('0.1')\n"
        "count: int = 7\n"
        "total = rate * count\n",
        encoding="utf-8",
    )

    assert scan_money_paths(tmp_path) == []


def test_contract_models_have_no_float_field() -> None:
    # The recursion is what catches `Optional[float]`. If it always returned False, the loop
    # below would pass no matter what the models declared.
    # `typing.Optional` is the shape pydantic reports for an `Annotated` union, so it is
    # exercised here even though `X | None` is the house style.
    assert _annotation_mentions_float(typing.Optional[float])  # noqa: UP045
    assert _annotation_mentions_float(int | float)
    assert not _annotation_mentions_float(int)

    models = [
        name
        for name in contracts.__all__
        if isinstance(getattr(contracts, name, None), type)
        and issubclass(getattr(contracts, name), pydantic.BaseModel)
    ]
    # An import loop that finds no model must not pass this test.
    assert len(models) >= 10, f"expected the contract models, found {models}"

    offenders = [
        f"{name}.{field_name}: {field.annotation}"
        for name in models
        for field_name, field in getattr(contracts, name).model_fields.items()
        if _annotation_mentions_float(field.annotation)
    ]
    listed = "\n".join(offenders)

    assert not offenders, f"float in a contract model field (anchor lines 124-128):\n{listed}"
