"""Repro probe: run with `.venv/bin/python tests/platform/_qa_probe_f1_residue.py`.

Not a test module (leading underscore, no `test_` prefix) -- the wiring for it lives in
`test_logging_mask_qa_remediation.py`. This prints the traceback so the failing line is
visible rather than inferred.
"""

import traceback
from collections.abc import Iterator, Mapping
from typing import Any

from pme.platform.logging import _mask


class HashableMapping(Mapping[str, Any]):
    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    def __hash__(self) -> int:
        return hash(frozenset(self._data))


member = HashableMapping({"authorization": "raw-secret-value"})
print("hash(member):", hash(member))
print("_mask(member):", _mask(member))
print("_mask(frozenset([member])):", end=" ")
try:
    print(_mask(frozenset({member})))
except Exception:
    print("RAISED")
    traceback.print_exc()
