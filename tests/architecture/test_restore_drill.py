from pathlib import Path

DRILL = Path(__file__).resolve().parents[2] / "deploy" / "restore_drill.sh"
DROP = "DROP TABLE IF EXISTS restore_probe"
OK_LINE = "OK: restored row count"


def drill_lines() -> list[str]:
    return DRILL.read_text().splitlines()


def test_the_drill_drops_its_probe_table() -> None:
    assert any(DROP in line for line in drill_lines()), f"{DRILL} never drops restore_probe"


def test_the_drop_runs_only_after_the_drill_reports_ok() -> None:
    lines = drill_lines()
    drop_at = next(index for index, line in enumerate(lines) if DROP in line)
    ok_at = next(index for index, line in enumerate(lines) if OK_LINE in line)

    assert drop_at > ok_at, (
        f"the drop is at line {drop_at + 1} and the OK line at {ok_at + 1}; "
        "the table is cleaned up before the drill has proved anything"
    )


def test_the_drill_fails_loudly_rather_than_exiting_zero_on_a_short_restore() -> None:
    text = DRILL.read_text()

    assert "set -euo pipefail" in text
    assert 'if [ "$actual" != "$expected" ]' in text
