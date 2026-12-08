"""pytest plugin: install one `_mask` mutant before collection.

    MASK_MUTANT=mask:set-without-guard PYTHONPATH=tests/qa_remediation \\
        .venv/bin/python -m pytest -p _mask_mutant_plugin \\
        tests/platform/test_logging_mask_widening.py -q

A mutant that leaves the suite green is a test that cannot tell the fix from the defect.
"""

import os

import mutants

_name = os.environ.get("MASK_MUTANT", "")
if _name:
    mutants.apply_mask_mutant(_name)
