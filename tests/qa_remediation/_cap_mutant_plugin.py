"""pytest plugin: install one `plan_window` mutant before collection.

    CAP_MUTANT=cap:reserve-period-only PYTHONPATH=tests/qa_remediation \\
        .venv/bin/python -m pytest -p _cap_mutant_plugin tests/store/test_partitions_cap.py -q

A mutant that leaves the suite green is a test that cannot tell the fix from the defect.
"""

import os

import mutants

_name = os.environ.get("CAP_MUTANT", "")
if _name:
    mutants.apply_cap_mutant(_name)
