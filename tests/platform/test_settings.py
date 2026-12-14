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

BIND_HOST_CODE = "from pme.platform.settings import settings\nprint(settings.api_bind_host)\n"

KALSHI_API_URL_CODE = "from pme.platform.settings import settings\nprint(settings.kalshi_api_url)\n"

# P6-D6: the unit was wrong, so the name is gone. `extra="forbid"` rejects an unknown
# key in a `.env` file but not in the process environment (pydantic-settings 2.x), so
# both halves are checked: the old name is not a field, and setting it moves nothing.
RENAMED_TIER_CODE = (
    "from pme.platform.settings import Settings, settings\n"
    "print('kalshi_tier_rps' in Settings.model_fields)\n"
    "print(settings.kalshi_tier_tokens_per_s)\n"
)

# Snake case: the validator's message names fields, not environment keys.
KALSHI_LANE_FIELDS = (
    "kalshi_tier_tokens_per_s_capture",
    "kalshi_tier_tokens_per_s_rest",
    "kalshi_tier_tokens_per_s_backfill",
)

# Anchor's PARTITION INTERVAL AND RETENTION block (lines 258-267) plus plan D-P4-02:
# these three windows are what partition maintenance drops past, so each default is
# pinned to the anchor's number rather than left to drift back to a smaller one.
RETENTION_DEFAULTS = [
    ("RETENTION_DAYS_BOOK_INDEX", "retention_days_book_index", "90"),
    ("RETENTION_DAYS_TRADE", "retention_days_trade", "365"),
    ("RETENTION_DAYS_EDGE_LADDER", "retention_days_edge_ladder", "90"),
]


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
    # P6-D6: the tier is the account budget, so zero is not "unlimited". A lane share is
    # allowed to be zero (a lane may be off); a lane *sum* above the tier is a
    # combination error, tested below rather than as a single field.
    ("KALSHI_TIER_TOKENS_PER_S", "0"),
    ("KALSHI_TIER_TOKENS_PER_S_CAPTURE", "-1"),
    # Anchor line 535 names these exact values as the ones that produce a wrong
    # number, so a set-but-zero value is refused, not accepted.
    ("FILL_RISK_MICROS", "0"),
    ("OPPORTUNITY_DECAY_FLOOR_MICROS", "0"),
    # The only barrier on the read routes; empty or guessable is not "set".
    ("API_STATIC_TOKEN", ""),
    ("API_STATIC_TOKEN", "tooshort"),
    # `ge=1` on every retention window: zero days would drop the partition a row was
    # just written into, and a negative day count has no meaning.
    *((key, bad) for key, _, _ in RETENTION_DEFAULTS for bad in ("0", "-1")),
    # Plan D-11: a zero rotation window or a zero buffer is not "unlimited", it is a
    # writer that never rotates or never accepts a frame.
    ("BRONZE_ROTATE_BYTES", "0"),
    ("BRONZE_ROTATE_SECONDS", "0"),
    ("BRONZE_BUFFER_BYTES", "0"),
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


# Anchor line 540: the API is bound to loopback unless an operator names another
# host. A default of `0.0.0.0` publishes an unauthenticated-except-token port on
# every interface of the host, and nothing in the process would say so.


def test_the_api_binds_to_loopback_by_default(tmp_path: pathlib.Path) -> None:
    result = run_child(child_env(API_BIND_HOST=None), BIND_HOST_CODE, tmp_path)

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "127.0.0.1", result.stdout


def test_the_api_bind_host_comes_from_the_environment(tmp_path: pathlib.Path) -> None:
    """The compose Prometheus needs `0.0.0.0` on a Linux host; it is opt-in, not a default."""
    result = run_child(child_env(API_BIND_HOST="0.0.0.0"), BIND_HOST_CODE, tmp_path)

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "0.0.0.0", result.stdout


@pytest.mark.parametrize(("key", "field", "days"), RETENTION_DEFAULTS)
def test_retention_default_matches_the_anchors_window(
    tmp_path: pathlib.Path, key: str, field: str, days: str
) -> None:
    """A default is only observable with the key absent, and `_env.py` sets all three."""
    code = f"from pme.platform.settings import settings\nprint(settings.{field})\n"

    result = run_child(child_env(**{key: None}), code, tmp_path)

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == days, (
        f"{key} default is {result.stdout.strip()}, the anchor says {days}"
    )


def test_main_passes_the_configured_bind_host_to_uvicorn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`python -m pme.api` passes the setting through; a hard-coded host is the bug."""
    import pme.api.__main__ as api_main
    from pme.platform.settings import settings

    recorded: dict[str, object] = {}

    def fake_run(app: str, **kwargs: object) -> None:
        recorded["app"] = app
        recorded.update(kwargs)

    # Patched by dotted path: the names are bound inside `pme.api.__main__`.
    monkeypatch.setattr("uvicorn.run", fake_run)
    monkeypatch.setattr(
        "pme.api.__main__.configure_logging", lambda level: recorded.update(level=level)
    )

    api_main.main()

    assert recorded["host"] == settings.api_bind_host
    assert recorded["host"] != "0.0.0.0"
    assert recorded["app"] == "pme.api.app:app"
    assert recorded["port"] == 8000
    # uvicorn's own log_config would reformat the JSON logs `configure_logging` set up.
    assert recorded["log_config"] is None
    assert recorded["level"] == settings.log_level


def test_the_s3_secret_never_reaches_repr_or_a_dump(tmp_path: pathlib.Path) -> None:
    """`SecretStr`: readable at use through `get_secret_value`, masked everywhere else."""
    secret = "S3SECRETVALUE-DO-NOT-LOG"
    code = (
        "from pme.platform.settings import settings\n"
        "print(repr(settings))\n"
        "print(settings.model_dump_json())\n"
        "print('READ', settings.s3_secret_access_key.get_secret_value())\n"
    )

    result = run_child(child_env(S3_SECRET_ACCESS_KEY=secret), code, tmp_path)

    assert result.returncode == 0, result.stderr
    lines = result.stdout.splitlines()
    # The last line proves the value really is the one under test; the rest prove it
    # reached neither the repr nor the serialized dump.
    assert lines[-1] == f"READ {secret}", result.stdout
    assert secret not in "\n".join(lines[:-1]), result.stdout


def test_a_lane_sum_above_the_tier_fails_at_import(tmp_path: pathlib.Path) -> None:
    """P6-D7: three buckets sized at the tier would triple the account's rate."""
    env = child_env(KALSHI_TIER_TOKENS_PER_S_CAPTURE="120", KALSHI_TIER_TOKENS_PER_S_BACKFILL="80")

    result = run_child(env, IMPORT_CODE, tmp_path)

    assert result.returncode != 0, result.stdout
    # The operator sees only this message, so it must name every number involved.
    for name in ("kalshi_tier_tokens_per_s", *KALSHI_LANE_FIELDS):
        assert name in result.stderr, result.stderr
    assert "240" in result.stderr, result.stderr
    assert "200" in result.stderr, result.stderr
    assert "ValidationError" in result.stderr, result.stderr


def test_lane_shares_summing_to_the_tier_import(tmp_path: pathlib.Path) -> None:
    """The boundary is `>`, not `>=`: the shares may spend the whole tier."""
    env = child_env(
        KALSHI_TIER_TOKENS_PER_S="200",
        KALSHI_TIER_TOKENS_PER_S_CAPTURE="120",
        KALSHI_TIER_TOKENS_PER_S_REST="40",
        KALSHI_TIER_TOKENS_PER_S_BACKFILL="40",
    )

    result = run_child(env, IMPORT_CODE, tmp_path)

    assert result.returncode == 0, result.stderr


def test_the_default_lane_shares_fit_the_default_tier(tmp_path: pathlib.Path) -> None:
    """A default set that exceeded its own tier would break every import in the suite."""
    env = child_env(
        KALSHI_TIER_TOKENS_PER_S=None,
        KALSHI_TIER_TOKENS_PER_S_CAPTURE=None,
        KALSHI_TIER_TOKENS_PER_S_REST=None,
        KALSHI_TIER_TOKENS_PER_S_BACKFILL=None,
    )

    result = run_child(env, IMPORT_CODE, tmp_path)

    assert result.returncode == 0, result.stderr


def test_the_kalshi_api_url_comes_from_the_environment(tmp_path: pathlib.Path) -> None:
    """The default is the live base; the prefix belongs to the value, not the client."""
    default = run_child(child_env(KALSHI_API_URL=None), KALSHI_API_URL_CODE, tmp_path)
    overridden = run_child(
        child_env(KALSHI_API_URL="http://127.0.0.1:9/trade-api/v2"), KALSHI_API_URL_CODE, tmp_path
    )

    assert default.returncode == 0, default.stderr
    assert default.stdout.strip() == "https://api.elections.kalshi.com/trade-api/v2", default.stdout
    assert overridden.returncode == 0, overridden.stderr
    assert overridden.stdout.strip() == "http://127.0.0.1:9/trade-api/v2", overridden.stdout


def test_a_kalshi_api_url_without_the_signed_prefix_fails_at_import(
    tmp_path: pathlib.Path,
) -> None:
    """The prefix is inside the signature, so naming the field alone is not enough."""
    result = run_child(
        child_env(KALSHI_API_URL="https://api.elections.kalshi.com"), IMPORT_CODE, tmp_path
    )

    assert result.returncode != 0, f"a prefixless base URL imported: {result.stdout}"
    assert "kalshi_api_url" in result.stderr, result.stderr
    # The value's own suffix, the prefix it needs, and why: the operator sees no code.
    assert "api.elections.kalshi.com" in result.stderr, result.stderr
    assert "/trade-api/v2" in result.stderr, result.stderr
    assert "signed" in result.stderr, result.stderr
    assert "ValidationError" in result.stderr, result.stderr


@pytest.mark.parametrize(
    "value",
    [
        "trade-api/v2",
        " /trade-api/v2",
        "ftp://api.elections.kalshi.com/trade-api/v2",
        "https://api.elections.kalshi.com/trade-api/v2?env=prod",
        # userinfo parses with a hostname, so only an explicit check keeps httpx from
        # putting `Authorization: Basic ...` on every request to the venue.
        "https://user:pw@api.elections.kalshi.com/trade-api/v2",
        "https://user:pw@/trade-api/v2",
    ],
)
def test_a_kalshi_api_url_that_cannot_carry_a_request_fails_at_import(
    tmp_path: pathlib.Path, value: str
) -> None:
    """A suffix check alone accepts `trade-api/v2` and ` /trade-api/v2`.

    Both then die on the first request as an `httpx.UnsupportedProtocol`, which is a
    configuration fault surfacing mid-capture instead of at start-up. The client needs a
    scheme and a host, and a query string is not part of a base URL.
    """
    result = run_child(child_env(KALSHI_API_URL=value), IMPORT_CODE, tmp_path)

    assert result.returncode != 0, f"{value!r} imported with no scheme or host"
    assert "kalshi_api_url" in result.stderr, result.stderr
    assert "ValidationError" in result.stderr, result.stderr


def test_a_trailing_slash_on_the_kalshi_api_url_is_normalised_away(
    tmp_path: pathlib.Path,
) -> None:
    """One trailing `/` is the same URL written another way, not a rejected value."""
    result = run_child(
        child_env(KALSHI_API_URL="https://api.elections.kalshi.com/trade-api/v2/"),
        KALSHI_API_URL_CODE,
        tmp_path,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "https://api.elections.kalshi.com/trade-api/v2", result.stdout


def test_the_documented_default_kalshi_api_url_still_imports(tmp_path: pathlib.Path) -> None:
    """The validator must not refuse the default the operator never sets."""
    result = run_child(child_env(KALSHI_API_URL=None), IMPORT_CODE, tmp_path)

    assert result.returncode == 0, result.stderr


def test_the_renamed_rate_setting_is_gone(tmp_path: pathlib.Path) -> None:
    """P6-D6: `kalshi_tier_rps` is retired, so the wrong unit cannot come back."""
    result = run_child(child_env(KALSHI_TIER_RPS="10"), RENAMED_TIER_CODE, tmp_path)

    assert result.returncode == 0, result.stderr
    # A field of that name would have taken 10 as the tier; an inert key leaves the default.
    assert result.stdout.split() == ["False", "200"], result.stdout


def test_the_old_rate_key_in_a_dotenv_file_fails_at_import(tmp_path: pathlib.Path) -> None:
    """`extra="forbid"`: a stale key in the operator's `.env` is refused, not ignored."""
    (tmp_path / ".env").write_text("KALSHI_TIER_RPS=10\n")

    result = run_child(full_env(), IMPORT_CODE, tmp_path)

    assert result.returncode != 0, result.stdout
    assert "kalshi_tier_rps" in result.stderr, result.stderr
    assert "ValidationError" in result.stderr, result.stderr


def test_settings_surface_holds_a_path_not_key_material() -> None:
    """`Settings` carries the key *path*; key material is never stored on it."""
    from pme.platform.settings import settings

    dumped = settings.model_dump_json()

    assert "BEGIN" not in dumped
    assert "PRIVATE KEY" not in dumped
    assert isinstance(settings.kalshi_private_key_path, pathlib.Path)
    # Round-trips as a path string, whatever path the host's environment names.
    as_json = f'"kalshi_private_key_path":"{settings.kalshi_private_key_path}"'
    assert as_json in dumped, dumped
