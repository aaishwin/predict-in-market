"""One-line regressions of the corrected contract, applied to the production source in memory.

Each mutant is `(file, old_text, new_text)`, and `old_text` must occur exactly once. The
plugins next to this file apply one mutant before pytest collects, so the test modules import
the mutated function exactly as they import the real one in a normal run.

Nothing here writes to `src/`: the mutated source is compiled from a string.
"""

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
    # The body before F2's remediation: only `period` is reserved.
    "cap:reserve-period-only": (
        PARTITIONS,
        CAP_RESERVE,
        CAP_RESERVE.replace("(period, last)", "(period,)"),
    ),
    # The body before any reservation: plain truncation from the oldest start.
    "cap:no-reservation": (PARTITIONS, CAP_RESERVE, CAP_RESERVE.replace("(period, last)", "()")),
    # Reserve the next partition but not today's.
    "cap:reserve-last-only": (
        PARTITIONS,
        CAP_RESERVE,
        CAP_RESERVE.replace("(period, last)", "(last,)"),
    ),
    # One over the cap.
    "cap:off-by-one-budget": (
        PARTITIONS,
        CAP_KEEP,
        CAP_KEEP.replace("MAX_CREATE_PER_RUN -", "MAX_CREATE_PER_RUN + 1 -"),
    ),
    # The gap budget goes to the newest starts instead of the oldest.
    "cap:newest-gap": (
        PARTITIONS,
        CAP_KEEP,
        "keep = {*candidates[-(MAX_CREATE_PER_RUN - len(must)) :], *must}",
    ),
    # The list is no longer sorted, so a caller's iteration order is arbitrary.
    "cap:unsorted": (PARTITIONS, "create = sorted(keep)", "create = list(keep)"),
}

MASK_MUTANTS: dict[str, tuple[str, str, str]] = {
    # Pre-F1 body: no set traversal, so a frozenset reaches the renderer verbatim.
    "mask:no-set-branch": (LOGGING, SET_BRANCH, ""),
    # The half fix: the set is rebuilt from masked members, with no guard.
    "mask:set-without-guard": (
        LOGGING,
        SET_BRANCH,
        "    if isinstance(value, (set, frozenset)):\n"
        "        return type(value)(_mask(item) for item in value)\n",
    ),
    # Catches the TypeError but hands back the unhashable members, losing the container.
    "mask:set-keeps-unhashable": (LOGGING, SET_TAIL, "            return masked\n"),
    # The `_fields` guard removed: an unrebuildable namedtuple drops the log line again.
    "mask:no-fields-guard": (
        LOGGING,
        '        if hasattr(value, "_fields"):',
        "        if False and hasattr(value, '_fields'):",
    ),
    # The sequence fallback removed: a non-namedtuple that cannot be rebuilt raises again.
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
    # `Mapping` narrowed back to `MutableMapping`: a read-only view is walked past.
    "mask:mutable-mapping-only": (
        LOGGING,
        "    if isinstance(value, Mapping):",
        "    if isinstance(value, MutableMapping):",
    ),
}


def mutated_module(relative: str, old: str, new: str) -> Any:
    """Compile the production source with one replacement under a throwaway module name."""
    path = REPO / relative
    source = path.read_text()
    if source.count(old) != 1:
        raise SystemExit(f"mutant anchor occurs {source.count(old)} times in {relative}: {old!r}")
    module = types.ModuleType(f"mutant_{path.stem}")
    module.__file__ = str(path)
    # `@dataclass` and friends resolve their module through `sys.modules`.
    sys.modules[module.__name__] = module
    exec(compile(source.replace(old, new, 1), str(path), "exec"), module.__dict__)
    return module


def apply_cap_mutant(name: str) -> None:
    """Swap `plan_window` for the mutant, before the test modules import it."""
    import pme.store.partitions as real

    module = mutated_module(*CAP_MUTANTS[name])
    # Share the registry object so a fixture's `monkeypatch.setitem` reaches the mutant.
    module.PARTITIONED = real.PARTITIONED
    module.MAX_CREATE_PER_RUN = real.MAX_CREATE_PER_RUN
    real.plan_window = module.plan_window


def apply_mask_mutant(name: str) -> None:
    """Swap `_mask`/`_mask_for_key` for the mutant, before the test modules import them."""
    import pme.platform.logging as real

    module = mutated_module(*MASK_MUTANTS[name])
    real._mask = module._mask
    real._mask_for_key = module._mask_for_key
