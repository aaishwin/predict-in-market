import sys
import types
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
PARTITIONS = "src/pme/store/partitions.py"
LOGGING = "src/pme/platform/logging.py"

CAP_RESERVE = (
    "    must = [start for start in (period, last) "
    "if lower <= start <= last and start not in starts]\n"
)
CAP_TARGET = "    target = MAX_CREATE_PER_RUN - len(must)\n"
CAP_LOOP = (
    "    candidates: list[date] = []\n"
    "    cursor = lower\n"
    "    while cursor <= last and len(candidates) < target:\n"
    "        if cursor not in starts:\n"
    "            candidates.append(cursor)\n"
    "        cursor = next_start(table, cursor)\n"
)
CAP_NEWEST_LOOP = (
    "    candidates: list[date] = []\n"
    "    cursor = lower\n"
    "    while cursor <= last:\n"
    "        if cursor not in starts:\n"
    "            candidates.append(cursor)\n"
    "        cursor = next_start(table, cursor)\n"
    "    candidates = candidates[-target:] if target > 0 else []\n"
)
CAP_CREATE = "    created_starts = sorted({*candidates, *must})\n"

SET_BRANCH = (
    "    if isinstance(old, (set, frozenset)):\n"
    "        try:\n"
    "            return type(old)(masked)\n"
    "        except TypeError:\n"
    "            return type(old)(hashable(item) for item in masked)\n"
)
SET_FALLBACK = "            return type(old)(hashable(item) for item in masked)\n"
FIELDS_GUARD = (
    '        return type(old)(*masked) if hasattr(old, "_fields") else type(old)(masked)\n'
)
SEQUENCE_BLOCK = (
    "    try:\n"
    '        return type(old)(*masked) if hasattr(old, "_fields") else type(old)(masked)\n'
    "    except TypeError:\n"
    "        return masked\n"
)
MAPPING_ENTER = (
    "        if not isinstance(item, _MASKABLE) or _is_secret(key, item) or len(path) >= depth:\n"
)

CAP_MUTANTS: dict[str, tuple[str, str, str]] = {
    "cap:reserve-period-only": (
        PARTITIONS,
        CAP_RESERVE,
        CAP_RESERVE.replace("(period, last)", "(period,)"),
    ),
    "cap:no-reservation": (
        PARTITIONS,
        CAP_RESERVE,
        CAP_RESERVE.replace("(period, last)", "()"),
    ),
    "cap:reserve-last-only": (
        PARTITIONS,
        CAP_RESERVE,
        CAP_RESERVE.replace("(period, last)", "(last,)"),
    ),
    "cap:off-by-one-budget": (
        PARTITIONS,
        CAP_TARGET,
        CAP_TARGET.replace("MAX_CREATE_PER_RUN -", "MAX_CREATE_PER_RUN + 1 -"),
    ),
    "cap:newest-gap": (PARTITIONS, CAP_LOOP, CAP_NEWEST_LOOP),
    "cap:unsorted": (
        PARTITIONS,
        CAP_CREATE,
        CAP_CREATE.replace(
            "sorted({*candidates, *must})", "sorted({*candidates, *must}, reverse=True)"
        ),
    ),
}

MASK_MUTANTS: dict[str, tuple[str, str, str]] = {
    "mask:no-set-branch": (LOGGING, SET_BRANCH, ""),
    "mask:set-without-guard": (
        LOGGING,
        SET_BRANCH,
        "    if isinstance(old, (set, frozenset)):\n        return type(old)(masked)\n",
    ),
    "mask:set-keeps-unhashable": (LOGGING, SET_FALLBACK, "            return masked\n"),
    "mask:no-fields-guard": (
        LOGGING,
        FIELDS_GUARD,
        "        return type(old)(masked)\n",
    ),
    "mask:no-sequence-fallback": (
        LOGGING,
        SEQUENCE_BLOCK,
        '    return type(old)(*masked) if hasattr(old, "_fields") else type(old)(masked)\n',
    ),
    "mask:mutable-mapping-only": (
        LOGGING,
        MAPPING_ENTER,
        "        if not isinstance(item, (MutableMapping, set, frozenset, list, tuple)) or "
        "_is_secret(key, item) or len(path) >= depth:\n",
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
    real.mask = module.mask
    real.mask_for_key = module.mask_for_key
