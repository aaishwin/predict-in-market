"""Mutation harness: run the suite against the pre-fix `_mask` body.

A test that passes under both the fixed and the broken implementation proves nothing
about the fix. This plugin swaps `pme.platform.logging._mask` for the pre-change body
before the test modules import it, so a green run under the mutation means the suite
cannot tell the two apart.

    PYTHONPATH=tests/platform .venv/bin/python -m pytest \
        -p _mask_mutation_harness tests/platform/test_logging_mask_containers.py -q

Expected: failures. A clean run here is a defect in the tests, not a good sign.
"""

from collections.abc import MutableMapping
from typing import Any

import pme.platform.logging as logging_module

REDACTED = "***"
_SECRET_KEYS = logging_module._SECRET_KEYS


def _mask_before_fix(value: Any) -> Any:
    if hasattr(value, "get_secret_value"):
        return REDACTED
    if isinstance(value, MutableMapping):
        return {key: _mask_before_fix_key(key, item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_mask_before_fix(item) for item in value)
    return value


def _mask_before_fix_key(key: object, value: Any) -> Any:
    if str(key).lower().replace("_", "-") in _SECRET_KEYS:
        return REDACTED
    return _mask_before_fix(value)


logging_module._mask = _mask_before_fix
