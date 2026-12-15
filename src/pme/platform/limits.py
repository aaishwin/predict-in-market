from typing import Any, Protocol


def check_caps(name: str, *ceilings: int | None, minimum: int = 1) -> None:
    for ceiling in ceilings:
        if ceiling is not None and ceiling < minimum:
            raise ValueError(f"{name}: {ceiling} is not a usable ceiling")


def page_limit(
    name: str, requested: int | None, default: int | None, ceiling: int | None
) -> int | None:
    if requested is None:
        return default
    if requested < 1:
        raise ValueError(f"{name}: a page size of {requested} is not positive")
    return requested if ceiling is None else min(requested, ceiling)


class Budget(Protocol):
    async def acquire(self, endpoint: Any, items: int = 1) -> None: ...
