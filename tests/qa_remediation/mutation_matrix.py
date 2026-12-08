"""Mutation matrix: does each remediation test still catch a broken implementation?

The question "was the test weakened?" is answered mechanically here. For each one-line
regression of the corrected contract, the production source is rebuilt with that line
changed (in memory, nothing is written to `src/`) and the remediation's own test modules are
re-run against it in a subprocess. A test that passes there cannot tell the fix from the
defect, whatever its docstring claims.

    .venv/bin/python tests/qa_remediation/mutation_matrix.py

Exit code 1 when a mutant is invisible to every test that passes on the corrected build.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from mutants import CAP_MUTANTS, MASK_MUTANTS

REPO = Path(__file__).resolve().parents[2]
PLUGIN_DIR = Path(__file__).resolve().parent

CAP_TESTS = [
    "tests/store/test_partitions_cap.py",
    "tests/store/test_partitions_cap_qa_remediation.py",
]
MASK_TESTS = [
    "tests/platform/test_logging_mask_widening.py",
    "tests/platform/test_logging_mask_containers.py",
    "tests/platform/test_logging_mask_qa_remediation.py",
]

_FAILED = re.compile(r"^(FAILED|ERROR) (\S+)", re.MULTILINE)


def run(tests: list[str], env_name: str | None = None, mutant: str | None = None) -> dict[str, str]:
    """Return {nodeid: 'pass'|'fail'} for one subprocess run of `tests`."""
    env = {k: v for k, v in os.environ.items() if k not in {"CAP_MUTANT", "MASK_MUTANT"}}
    env["PYTHONPATH"] = str(PLUGIN_DIR)
    command = [sys.executable, "-m", "pytest", *tests, "-q", "--no-header"]
    command += ["-p", "no:cacheprovider"]
    if env_name and mutant:
        env[env_name] = mutant
        command += ["-p", f"_{env_name.split('_')[0].lower()}_mutant_plugin"]
    completed = subprocess.run(command, cwd=REPO, env=env, capture_output=True, text=True)
    failed = {node: "fail" for _, node in _FAILED.findall(completed.stdout)}
    if re.search(r"(\d+) passed", completed.stdout) is None and not failed:
        raise SystemExit(f"could not read a pytest summary:\n{completed.stdout[-3000:]}")
    return failed


def collected(tests: list[str]) -> list[str]:
    command = [sys.executable, "-m", "pytest", *tests, "-q", "--collect-only"]
    completed = subprocess.run(
        [*command, "--no-header", "-p", "no:cacheprovider"],
        cwd=REPO,
        capture_output=True,
        text=True,
    )
    return [
        line.strip()
        for line in completed.stdout.splitlines()
        if "::" in line and line.startswith("tests/")
    ]


# The tests the remediation rewrote. A rewrite that survives a mutant is the finding.
WATCHED = (
    "test_a_typo_year_in_a_monthly_child_name_is_capped_and_deferred",
    "test_the_capped_window_keeps_todays_partition_and_not_only_the_oldest",
    "test_just_over_the_cap_keeps_todays_partition_and_the_next_one",
    "test_a_two_year_monthly_gap_is_capped_at_24_one_month_partitions",
    "test_a_set_of_a_non_rebuildable_tuple_subclass_stays_hashable_and_redacts",
    "test_a_set_of_a_namedtuple_with_an_extra_constructor_arg_stays_hashable",
    "test_end_to_end_a_set_of_tuple_subclasses_still_emits_one_redacted_line",
    "test_a_tuple_subclass_without_fields_falls_back_to_a_list",
    "test_a_namedtuple_needing_an_extra_constructor_argument_falls_back_to_a_list",
    "test_no_fields_tuple_subclass_falls_back_to_a_list_instead_of_raising",
    "test_namedtuple_with_extra_constructor_arg_falls_back_to_a_list",
    "test_fields_marker_on_a_non_namedtuple_falls_back_to_a_list",
)


def main() -> int:
    survived = 0
    watched: dict[str, dict[str, bool]] = {name: {} for name in WATCHED}
    for label, tests, mutants, env_name in (
        ("cap", CAP_TESTS, CAP_MUTANTS, "CAP_MUTANT"),
        ("mask", MASK_TESTS, MASK_MUTANTS, "MASK_MUTANT"),
    ):
        nodes = collected(tests)
        baseline = run(tests)
        green = [node for node in nodes if node not in baseline]
        print(f"\n== {label}: {len(nodes)} collected, baseline {len(green)} pass ==")
        for node in baseline:
            print(f"  baseline fail: {node}")
        for name in mutants:
            failed = run(tests, env_name, name)
            killers = [node for node in green if node in failed]
            print(f"\n  {name}: killed by {len(killers)}/{len(green)} passing tests")
            if not killers:
                print("    SURVIVED -- no test distinguishes the fix from this mutant")
                survived += 1
            for node in killers:
                print(f"    killed: {node.split('::', 1)[-1]}")
            for node in green:
                short = node.split("::", 1)[-1].split("[")[0]
                if short in watched:
                    watched[short][name] = node in failed

    print("\n== the rewritten tests, per mutant (K = killed it, . = survived) ==")
    for name in WATCHED:
        row = "".join("K" if watched[name].get(mutant) else "." for mutant in watched[name])
        print(f"  {row}  {name}")
    print(f"\nmutants that survived: {survived}")
    return 1 if survived else 0


if __name__ == "__main__":
    sys.exit(main())
