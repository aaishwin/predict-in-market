from __future__ import annotations

import sys
import types
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
PARTITIONS = "src/pme/store/partitions.py"
LOGGING = "src/pme/platform/logging.py"

CAP_RESERVE = (
    "must = [start for start in (period, last) if start in candidates]\n"
    "        keep = {*candidates[: MAX_CREATE_PER_RUN - len(must)], *must}"
)
CAP_KEEP = "keep = {*candidates[: MAX_CREATE_PER_RUN - len(must)], *must}"

SET_TAIL = (
    "            return type(value)(tuple(item) if isinstance(item, list) "
    "else item for item in masked)\n"
)
SET_BRANCH = (
    "    if isinstance(value, (set, frozenset)):\n"
    "        masked = [_mask(item) for item in value]\n"
    "        try:\n"
    "            return type(value)(masked)\n"
    "        except TypeError:\n"
    "            # A member rebuilt as a list is unhashable and cannot sit in a set; a tuple "
    "keeps\n"
    "            # the redacted value and stays hashable, which beats dropping the log line.\n"
    + SET_TAIL
)

CAP_MUTANTS: dict[str, tuple[str, str, str]] = {
    "cap:reserve-period-only": (
        PARTITIONS,
        CAP_RESERVE,
        CAP_RESERVE.replace("(period, last)", "(period,)"),
    ),
    "cap:no-reservation": (PARTITIONS, CAP_RESERVE, CAP_RESERVE.replace("(period, last)", "()")),
    "cap:reserve-last-only": (
        PARTITIONS,
        CAP_RESERVE,
        CAP_RESERVE.replace("(period, last)", "(last,)"),
    ),
    "cap:off-by-one-budget": (
        PARTITIONS,
        CAP_KEEP,
        CAP_KEEP.replace("MAX_CREATE_PER_RUN -", "MAX_CREATE_PER_RUN + 1 -"),
    ),
    "cap:newest-gap": (
        PARTITIONS,
        CAP_KEEP,
        "keep = {*candidates[-(MAX_CREATE_PER_RUN - len(must)) :], *must}",
    ),
    "cap:unsorted": (PARTITIONS, "create = sorted(keep)", "create = list(keep)"),
}

MASK_MUTANTS: dict[str, tuple[str, str, str]] = {
    "mask:no-set-branch": (LOGGING, SET_BRANCH, ""),
    "mask:set-without-guard": (
        LOGGING,
        SET_BRANCH,
        "    if isinstance(value, (set, frozenset)):\n"
        "        return type(value)(_mask(item) for item in value)\n",
    ),
    "mask:set-keeps-unhashable": (LOGGING, SET_TAIL, "            return masked\n"),
    "mask:no-fields-guard": (
        LOGGING,
        '        if hasattr(value, "_fields"):',
        "        if False and hasattr(value, '_fields'):",
    ),
    "mask:no-sequence-fallback": (
        LOGGING,
        "        try:\n"
        "            return type(value)(masked)\n"
        "        except TypeError:\n"
        "            # A tuple subclass whose `__new__` takes N positional args and exposes no\n"
        "            # `_fields` cannot be rebuilt from one iterable. A list keeps the redacted\n"
        "            # values instead of dropping the log line, which is the worse failure.\n"
        "            return masked\n",
        "        return type(value)(masked)\n",
    ),
    "mask:mutable-mapping-only": (
        LOGGING,
        "    if isinstance(value, Mapping):",
        "    if isinstance(value, MutableMapping):",
    ),
}


def mutated_module(relative: str, old: str, new: str) -> Any:
    path = REPO / relative
    source = path.read_text()
    if source.count(old) != 1:
        raise SystemExit(f"mutant anchor occurs {source.count(old)} times in {relative}: {old!r}")
    module = types.ModuleType(f"mutant_{path.stem}")
    module.__file__ = str(path)
    sys.modules[module.__name__] = module
    exec(compile(source.replace(old, new, 1), str(path), "exec"), module.__dict__)
    return module


def apply_cap_mutant(name: str) -> None:
    import pme.store.partitions as real

    module = mutated_module(*CAP_MUTANTS[name])
    module.PARTITIONED = real.PARTITIONED
    module.MAX_CREATE_PER_RUN = real.MAX_CREATE_PER_RUN
    real.plan_window = module.plan_window


def apply_mask_mutant(name: str) -> None:
    import pme.platform.logging as real

    module = mutated_module(*MASK_MUTANTS[name])
    real._mask = module._mask
    real._mask_for_key = module._mask_for_key
