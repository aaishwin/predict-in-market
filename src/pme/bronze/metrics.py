from typing import Literal

from pme.platform.metrics import bronze_writes_total

Outcome = Literal["ok", "error", "dropped"]


def count(outcome: Outcome, frames: int) -> None:
    bronze_writes_total.labels(outcome=outcome).inc(frames)
