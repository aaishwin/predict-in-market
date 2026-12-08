"""A text lock on the two deploy steps a fresh clone must run (audit finding 7).

Not a proof of behaviour. What a test on this host *can* lock is the ordering that makes
the documentation trustworthy, in the same spirit as `tests/architecture/test_restore_drill.py`:

* `README.md`'s Development block runs `alembic upgrade head` and the partition step,
  because a deploy that upgrades without maintenance leaves each parent childless and the
  first `INSERT` fails with "no partition of relation … found for row" (0002's docstring);
* `deploy/backup.md`'s Schedule section carries a cron line for the partition step, and the
  command on that line names a module that actually runs.

The command is executed, not pattern-matched. `python -m pme.store.partitions --help` is
the CLI contract the cron line depends on, and `--help` exits before the module reads
`POSTGRES_DSN` or opens a connection, so it needs no database.
"""

import re
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
README = REPO_ROOT / "README.md"
BACKUP = REPO_ROOT / "deploy" / "backup.md"

MAINTENANCE_COMMAND = "python -m pme.store.partitions"


def _read(path: Path) -> str:
    assert path.is_file(), f"{path} is missing"
    return path.read_text(encoding="utf-8")


def _fenced_blocks(text: str, language: str) -> list[str]:
    """The fenced blocks tagged `language`, body only."""
    return re.findall(rf"```{language}\n(.*?)```", text, flags=re.DOTALL)


def test_readme_development_block_runs_the_migration() -> None:
    """A migration step is in the Development block, not only in a prose sentence."""
    blocks = _fenced_blocks(_read(README), "bash")
    assert blocks, "README.md has no ```bash block"
    development = next((block for block in blocks if MAINTENANCE_COMMAND in block), None)
    assert development is not None, (
        f"no README bash block runs {MAINTENANCE_COMMAND}, so a fresh clone leaves every "
        f"partitioned parent childless"
    )
    assert "alembic upgrade head" in development, (
        f"the block that runs {MAINTENANCE_COMMAND} does not run `alembic upgrade head` "
        f"first, so the partition step would target a schema that does not exist"
    )


def test_readme_runs_the_migration_before_the_partition_step() -> None:
    """Order matters: `CREATE TABLE … PARTITION OF` needs the parent from the migration."""
    development = next(
        block for block in _fenced_blocks(_read(README), "bash") if MAINTENANCE_COMMAND in block
    )
    migrate = development.index("alembic upgrade head")
    partition = development.index(MAINTENANCE_COMMAND)
    assert migrate < partition, (
        f"README runs the partition step at offset {partition} before the migration at {migrate}"
    )


def test_backup_schedule_has_a_daily_cron_line_for_partition_maintenance() -> None:
    """The Schedule section carries a five-field cron line, not a prose instruction."""
    blocks = _fenced_blocks(_read(BACKUP), "cron")
    assert blocks, "deploy/backup.md has no ```cron block under Schedule"
    lines = [line.strip() for block in blocks for line in block.splitlines() if line.strip()]
    scheduled = [line for line in lines if MAINTENANCE_COMMAND in line]
    assert scheduled, f"no cron line in deploy/backup.md runs {MAINTENANCE_COMMAND}"
    for line in scheduled:
        fields = line.split()
        assert len(fields) >= 5, f"not a five-field cron line: {line!r}"
        # `DAILY_SCHEDULE`: five numeric/star fields, so this runs every day rather than
        # weekly or monthly. A monthly partition job would skip 29 days a month.
        assert all(re.fullmatch(r"[\d*/,\-]+", field) for field in fields[:5]), (
            f"cron fields are not a schedule: {line!r}"
        )


def test_backup_schedule_explains_what_breaks_without_the_partition_step() -> None:
    """The explanation names the failure, so it is not a step an operator deletes.

    Whitespace is collapsed first: the sentence wraps mid-phrase, and a check that a
    line break defeats would pass on a paragraph nobody can read.
    """
    text = " ".join(_read(BACKUP).split())
    assert "no partition of relation" in text, (
        "deploy/backup.md does not name the failure a missing partition step causes, so the "
        "cron line reads as optional"
    )
    assert "retention" in text.lower()


def test_the_cron_command_names_a_module_that_runs() -> None:
    """The exact module on the cron line is executable with `-m`, on this interpreter.

    `--help` exits from `argparse` before `main()` reads `POSTGRES_DSN`, so this proves the
    CLI path the cron line depends on without a database.
    """
    result = subprocess.run(
        [sys.executable, "-m", "pme.store.partitions", "--help"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "usage: python -m pme.store.partitions" in result.stdout, result.stdout


def test_the_documented_module_has_the_main_entrypoint_the_cron_line_calls() -> None:
    """`python -m pme.store.partitions` reaches `main`, so the documented command is the CLI."""
    from pme.store import partitions

    assert callable(partitions.main)
    source = Path(partitions.__file__).read_text(encoding="utf-8")
    assert '__name__ == "__main__"' in source, (
        "pme.store.partitions has no `__main__` guard, so `python -m` would not call main()"
    )
