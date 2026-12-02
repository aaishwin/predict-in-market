"""Fail-closed settings (anchor lines 535, 540).

Every case runs `python -c "import pme.platform.settings"` in a child process with a
scrubbed environment and `cwd=tmp_path`, per Decision 6: a module whose import raised
leaves `sys.modules` poisoned, and a `.env` in the repo root must not be able to
satisfy a field the child is meant to be missing.
"""



import pathlib
import subprocess
import sys

import pytest
from _env import REQUIRED_FAIL_CLOSED, child_env, full_env

IMPORT_CODE = "import pme.platform.settings"

ROUND_TRIP_CODE = (
    "from pme.platform.settings import settings\n"
    "print(settings.ladder_clip_basis)\n"
    "print(settings.conflation_interval_ms_polymarket)\n"
    "print(type(settings.api_static_token).__name__)\n"
)


def run_child(
    env: dict[str, str], code: str, cwd: pathlib.Path
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", code],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


# The anchor's five, plus the operator token: an empty shared token would let a
# forgotten variable ship an open API, which is the same fail-closed argument.
@pytest.mark.parametrize("missing", [*REQUIRED_FAIL_CLOSED, "API_STATIC_TOKEN"])
def test_missing_required_field_fails_at_import(tmp_path: pathlib.Path, missing: str) -> None:
    result = run_child(child_env(**{missing: None}), IMPORT_CODE, tmp_path)

    assert result.returncode != 0, f"{missing} unset still imported: {result.stdout}"
    # Pydantic names the field in snake case, so the env key is lowercased here.
    assert missing.lower() in result.stderr, result.stderr
    assert "ValidationError" in result.stderr, result.stderr


# Anchor line 535 forbids a wrong number as much as a missing key, so a value that
# parses but violates the field's bound must also kill the import.
INVALID_VALUES = [
    ("LADDER_CLIP_MICROS", "0"),
    ("CONFLATION_INTERVAL_MS_KALSHI", "-1"),
    ("LADDER_CLIP_BASIS", "shares"),
    ("SPILL_BUFFER_BYTES", "0"),
    ("LOG_LEVEL", "DEBUGX"),
    ("KALSHI_TIER_RPS", "0"),
    # Anchor line 535 names these exact values as the ones that produce a wrong
    # number, so a set-but-zero value is refused, not accepted.
    ("FILL_RISK_MICROS", "0"),
    ("OPPORTUNITY_DECAY_FLOOR_MICROS", "0"),
    # The only barrier on the read routes; empty or guessable is not "set".
    ("API_STATIC_TOKEN", ""),
    ("API_STATIC_TOKEN", "tooshort"),
]


@pytest.mark.parametrize(("key", "value"), INVALID_VALUES)
def test_out_of_range_value_fails_at_import(tmp_path: pathlib.Path, key: str, value: str) -> None:
    result = run_child(child_env(**{key: value}), IMPORT_CODE, tmp_path)

    assert result.returncode != 0, f"{key}={value} imported: {result.stdout}"
    assert key.lower() in result.stderr, result.stderr
    assert "ValidationError" in result.stderr, result.stderr


def test_a_rejected_secret_never_reaches_stderr(tmp_path: pathlib.Path) -> None:
    """`hide_input_in_errors`: a validation failure must not print the secret."""
    secret = "SUPERSECRETVALUE-DO-NOT-LOG"
    env = child_env(API_STATIC_TOKEN=secret, LADDER_CLIP_BASIS="nonsense")

    result = run_child(env, IMPORT_CODE, tmp_path)

    assert result.returncode != 0, result.stdout
    assert secret[:6] not in result.stderr, result.stderr
    assert "ValidationError" in result.stderr, result.stderr


def test_complete_environment_imports(tmp_path: pathlib.Path) -> None:
    result = run_child(full_env(), IMPORT_CODE, tmp_path)

    assert result.returncode == 0, result.stderr
    assert result.stderr == ""


def test_populated_environment_round_trips(tmp_path: pathlib.Path) -> None:
    result = run_child(full_env(), ROUND_TRIP_CODE, tmp_path)

    assert result.returncode == 0, result.stderr
    assert result.stdout.split() == ["contract", "0", "SecretStr"], result.stdout


def test_settings_surface_holds_a_path_not_key_material() -> None:
    """`Settings` carries the key *path*; key material is never stored on it."""
    from pme.platform.settings import settings  # type: ignore[import-untyped]

    dumped = settings.model_dump_json()

    assert "BEGIN" not in dumped
    assert "PRIVATE KEY" not in dumped
    assert isinstance(settings.kalshi_private_key_path, pathlib.Path)
    # Round-trips as a path string, whatever path the host's environment names.
    as_json = f'"kalshi_private_key_path":"{settings.kalshi_private_key_path}"'
    assert as_json in dumped, dumped
