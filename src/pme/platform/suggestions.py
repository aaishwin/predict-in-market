from collections.abc import Sequence

from rapidfuzz import process

MIN_SCORE = 60


def nearest_match(
    value: object, choices: Sequence[str], *, score_cutoff: int = MIN_SCORE
) -> str | None:
    if not isinstance(value, str) or not value or not choices:
        return None
    match = process.extractOne(value, choices, score_cutoff=score_cutoff)
    return None if match is None else str(match[0])
