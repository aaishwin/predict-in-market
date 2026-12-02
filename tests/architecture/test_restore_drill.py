"""A text lock on the restore drill (anchor line 540).

This is not a proof of behaviour. The drill needs a container runtime, a Postgres
image and a pgBackRest repository, so the only real proof is CI's `infra` job
running `deploy/restore_drill.sh`. What a test on this host *can* lock is the
ordering that makes the drill's own evidence trustworthy:

- the probe table is dropped, so re-running the drill does not leave a 5000-row
  table in the dev database;
- the drop sits AFTER the `OK: restored row count` line and after the comparison
  exit, so a failed drill leaves the table behind as the evidence to inspect
  instead of cleaning up after itself and reporting success by silence.
"""

from pathlib import Path

DRILL = Path(__file__).resolve().parents[2] / "deploy" / "restore_drill.sh"
DROP = "DROP TABLE IF EXISTS restore_probe"
OK_LINE = "OK: restored row count"


def _lines() -> list[str]:
    return DRILL.read_text().splitlines()


def test_the_drill_drops_its_probe_table() -> None:
    assert any(DROP in line for line in _lines()), f"{DRILL} never drops restore_probe"


def test_the_drop_runs_only_after_the_drill_reports_ok() -> None:
    """A drop before the assertion would delete the evidence a failed drill needs."""
    lines = _lines()
    drop_at = next(index for index, line in enumerate(lines) if DROP in line)
    ok_at = next(index for index, line in enumerate(lines) if OK_LINE in line)

    assert drop_at > ok_at, (
        f"the drop is at line {drop_at + 1} and the OK line at {ok_at + 1}; "
        "the table is cleaned up before the drill has proved anything"
    )


def test_the_drill_fails_loudly_rather_than_exiting_zero_on_a_short_restore() -> None:
    """`set -euo pipefail` plus an explicit comparison: a short restore is not a pass."""
    text = DRILL.read_text()

    assert "set -euo pipefail" in text
    assert 'if [ "$actual" != "$expected" ]' in text
