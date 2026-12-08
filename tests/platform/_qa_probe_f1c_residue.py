"""Repro: `.venv/bin/python tests/platform/_qa_probe_f1c_residue.py`.

Not a test module (leading underscore, no `test_` prefix). Enumerates leaf values inside a
hashable `Mapping` set member and prints the exception each one raises, so the F1c residue
is visible verbatim rather than inferred from a truncated traceback.
"""

from collections import deque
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
        return 7


LEAVES: list[tuple[str, Any]] = [
    ("bytearray", bytearray(b"x")),
    ("memoryview-writable", memoryview(bytearray(b"x"))),
    ("memoryview-readonly", memoryview(b"x")),
    ("deque", deque([1])),
    ("dict-keys-view", {"a": 1}.keys()),
]

for label, leaf in LEAVES:
    member = HashableMapping({"k": leaf})
    try:
        print(f"{label}: OK {_mask(frozenset({member}))!r}")
    except Exception as exc:
        print(f"{label}: {type(exc).__name__}: {exc}")
