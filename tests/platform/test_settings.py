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

POLYMARKET_URL_CODE = (
    "from pme.platform.settings import settings\n"
    "print(settings.pm_gamma_url, settings.pm_clob_url, settings.pm_data_url)\n"
)

RENAMED_TIER_CODE = (
    "from pme.platform.settings import Settings, settings\n"
    "print('kalshi_tier_rps' in Settings.model_fields)\n"
    "print(settings.kalshi_tier_tokens_per_s)\n"
)

KALSHI_LANE_FIELDS = (
    "kalshi_tier_tokens_per_s_capture",
    "kalshi_tier_tokens_per_s_rest",
    "kalshi_tier_tokens_per_s_backfill",
)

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


@pytest.mark.parametrize("missing", [*REQUIRED_FAIL_CLOSED, "API_STATIC_TOKEN"])
def test_missing_required_field_fails_at_import(tmp_path: pathlib.Path, missing: str) -> None:
    result = run_child(child_env(**{missing: None}), IMPORT_CODE, tmp_path)

    assert result.returncode != 0, f"{missing} unset still imported: {result.stdout}"
    assert missing.lower() in result.stderr, result.stderr
    assert "ValidationError" in result.stderr, result.stderr


INVALID_VALUES = [
    ("LADDER_CLIP_MICROS", "0"),
    ("CONFLATION_INTERVAL_MS_KALSHI", "-1"),
    ("LADDER_CLIP_BASIS", "shares"),
    ("SPILL_BUFFER_BYTES", "0"),
    ("LOG_LEVEL", "DEBUGX"),
    ("KALSHI_TIER_TOKENS_PER_S", "0"),
    ("KALSHI_TIER_TOKENS_PER_S_CAPTURE", "-1"),
    ("FILL_RISK_MICROS", "0"),
    ("OPPORTUNITY_DECAY_FLOOR_MICROS", "0"),
    ("API_STATIC_TOKEN", ""),
    ("API_STATIC_TOKEN", "tooshort"),
    *((key, bad) for key, _, _ in RETENTION_DEFAULTS for bad in ("0", "-1")),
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


@pytest.mark.parametrize("value", ["0", "1"])
def test_a_rest_lane_below_two_tokens_per_s_fails_at_import(
    tmp_path: pathlib.Path, value: str
) -> None:
    result = run_child(child_env(KALSHI_TIER_TOKENS_PER_S_REST=value), IMPORT_CODE, tmp_path)

    assert result.returncode != 0, (
        f"KALSHI_TIER_TOKENS_PER_S_REST={value} imported: {result.stdout}"
    )
    assert "kalshi_tier_tokens_per_s_rest" in result.stderr, result.stderr
    assert "ValidationError" in result.stderr, result.stderr


def test_a_rest_lane_of_two_tokens_per_s_imports(tmp_path: pathlib.Path) -> None:
    env = child_env(
        KALSHI_TIER_TOKENS_PER_S="200",
        KALSHI_TIER_TOKENS_PER_S_CAPTURE="120",
        KALSHI_TIER_TOKENS_PER_S_REST="2",
        KALSHI_TIER_TOKENS_PER_S_BACKFILL="40",
    )

    result = run_child(env, IMPORT_CODE, tmp_path)

    assert result.returncode == 0, result.stderr


def test_a_rejected_secret_never_reaches_stderr(tmp_path: pathlib.Path) -> None:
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


def test_the_api_binds_to_loopback_by_default(tmp_path: pathlib.Path) -> None:
    result = run_child(child_env(API_BIND_HOST=None), BIND_HOST_CODE, tmp_path)

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "127.0.0.1", result.stdout


def test_the_api_bind_host_comes_from_the_environment(tmp_path: pathlib.Path) -> None:
    result = run_child(child_env(API_BIND_HOST="0.0.0.0"), BIND_HOST_CODE, tmp_path)

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "0.0.0.0", result.stdout


@pytest.mark.parametrize(("key", "field", "days"), RETENTION_DEFAULTS)
def test_retention_default_matches_the_anchors_window(
    tmp_path: pathlib.Path, key: str, field: str, days: str
) -> None:
    code = f"from pme.platform.settings import settings\nprint(settings.{field})\n"

    result = run_child(child_env(**{key: None}), code, tmp_path)

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == days, (
        f"{key} default is {result.stdout.strip()}, the anchor says {days}"
    )


def test_main_passes_the_configured_bind_host_to_uvicorn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pme.api.__main__ as api_main
    from pme.platform.settings import settings

    recorded: dict[str, object] = {}

    def fake_run(app: str, **kwargs: object) -> None:
        recorded["app"] = app
        recorded.update(kwargs)

    monkeypatch.setattr("uvicorn.run", fake_run)
    monkeypatch.setattr(
        "pme.api.__main__.configure_logging", lambda level: recorded.update(level=level)
    )

    api_main.main()

    assert recorded["host"] == settings.api_bind_host
    assert recorded["host"] != "0.0.0.0"
    assert recorded["app"] == "pme.api.app:app"
    assert recorded["port"] == 8000
    assert recorded["log_config"] is None
    assert recorded["level"] == settings.log_level


def test_the_s3_secret_never_reaches_repr_or_a_dump(tmp_path: pathlib.Path) -> None:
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
    assert lines[-1] == f"READ {secret}", result.stdout
    assert secret not in "\n".join(lines[:-1]), result.stdout


def test_a_lane_sum_above_the_tier_fails_at_import(tmp_path: pathlib.Path) -> None:
    env = child_env(KALSHI_TIER_TOKENS_PER_S_CAPTURE="120", KALSHI_TIER_TOKENS_PER_S_BACKFILL="80")

    result = run_child(env, IMPORT_CODE, tmp_path)

    assert result.returncode != 0, result.stdout
    for name in ("kalshi_tier_tokens_per_s", *KALSHI_LANE_FIELDS):
        assert name in result.stderr, result.stderr
    assert "240" in result.stderr, result.stderr
    assert "200" in result.stderr, result.stderr
    assert "ValidationError" in result.stderr, result.stderr


def test_lane_shares_summing_to_the_tier_import(tmp_path: pathlib.Path) -> None:
    env = child_env(
        KALSHI_TIER_TOKENS_PER_S="200",
        KALSHI_TIER_TOKENS_PER_S_CAPTURE="120",
        KALSHI_TIER_TOKENS_PER_S_REST="40",
        KALSHI_TIER_TOKENS_PER_S_BACKFILL="40",
    )

    result = run_child(env, IMPORT_CODE, tmp_path)

    assert result.returncode == 0, result.stderr


def test_the_default_lane_shares_fit_the_default_tier(tmp_path: pathlib.Path) -> None:
    env = child_env(
        KALSHI_TIER_TOKENS_PER_S=None,
        KALSHI_TIER_TOKENS_PER_S_CAPTURE=None,
        KALSHI_TIER_TOKENS_PER_S_REST=None,
        KALSHI_TIER_TOKENS_PER_S_BACKFILL=None,
    )

    result = run_child(env, IMPORT_CODE, tmp_path)

    assert result.returncode == 0, result.stderr


def test_the_kalshi_api_url_comes_from_the_environment(tmp_path: pathlib.Path) -> None:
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
    result = run_child(
        child_env(KALSHI_API_URL="https://api.elections.kalshi.com"), IMPORT_CODE, tmp_path
    )

    assert result.returncode != 0, f"a prefixless base URL imported: {result.stdout}"
    assert "kalshi_api_url" in result.stderr, result.stderr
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
        "https://user:pw@api.elections.kalshi.com/trade-api/v2",
        "https://user:pw@/trade-api/v2",
    ],
)
def test_a_kalshi_api_url_that_cannot_carry_a_request_fails_at_import(
    tmp_path: pathlib.Path, value: str
) -> None:
    result = run_child(child_env(KALSHI_API_URL=value), IMPORT_CODE, tmp_path)

    assert result.returncode != 0, f"{value!r} imported with no scheme or host"
    assert "kalshi_api_url" in result.stderr, result.stderr
    assert "ValidationError" in result.stderr, result.stderr


def test_a_trailing_slash_on_the_kalshi_api_url_is_normalised_away(
    tmp_path: pathlib.Path,
) -> None:
    result = run_child(
        child_env(KALSHI_API_URL="https://api.elections.kalshi.com/trade-api/v2/"),
        KALSHI_API_URL_CODE,
        tmp_path,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "https://api.elections.kalshi.com/trade-api/v2", result.stdout


def test_the_documented_default_kalshi_api_url_still_imports(tmp_path: pathlib.Path) -> None:
    result = run_child(child_env(KALSHI_API_URL=None), IMPORT_CODE, tmp_path)

    assert result.returncode == 0, result.stderr


POLYMARKET_URL_FIELDS = ("PM_GAMMA_URL", "PM_CLOB_URL", "PM_DATA_URL")

POLYMARKET_URL_DEFAULTS = (
    "https://gamma-api.polymarket.com",
    "https://clob.polymarket.com",
    "https://data-api.polymarket.com",
)

INVALID_POLYMARKET_URLS = [
    ("PM_DATA_URL", "https://data-api.polymarket.com/v2"),
    ("PM_GAMMA_URL", "https://gamma-api.polymarket.com/markets"),
    ("PM_CLOB_URL", "https://user:pass@clob.polymarket.com"),
    ("PM_DATA_URL", "data-api.polymarket.com"),
    ("PM_GAMMA_URL", "/gamma-api.polymarket.com"),
]


@pytest.mark.parametrize(("key", "value"), INVALID_POLYMARKET_URLS)
def test_a_polymarket_base_url_that_is_not_a_bare_host_fails_at_import(
    tmp_path: pathlib.Path, key: str, value: str
) -> None:
    result = run_child(child_env(**{key: value}), IMPORT_CODE, tmp_path)

    assert result.returncode != 0, f"{key}={value} imported: {result.stdout}"
    assert key.lower() in result.stderr, result.stderr
    assert "ValidationError" in result.stderr, result.stderr


def test_the_polymarket_base_urls_default_to_bare_hosts(tmp_path: pathlib.Path) -> None:
    result = run_child(
        child_env(**{key: None for key in POLYMARKET_URL_FIELDS}), POLYMARKET_URL_CODE, tmp_path
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.split() == list(POLYMARKET_URL_DEFAULTS), result.stdout


def test_the_polymarket_base_urls_come_from_the_environment(tmp_path: pathlib.Path) -> None:
    result = run_child(
        child_env(
            PM_GAMMA_URL="http://127.0.0.1:9001",
            PM_CLOB_URL="http://127.0.0.1:9002",
            PM_DATA_URL="https://data-api.polymarket.com/",
        ),
        POLYMARKET_URL_CODE,
        tmp_path,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.split() == [
        "http://127.0.0.1:9001",
        "http://127.0.0.1:9002",
        "https://data-api.polymarket.com",
    ], result.stdout


def test_the_renamed_rate_setting_is_gone(tmp_path: pathlib.Path) -> None:
    result = run_child(child_env(KALSHI_TIER_RPS="10"), RENAMED_TIER_CODE, tmp_path)

    assert result.returncode == 0, result.stderr
    assert result.stdout.split() == ["False", "200"], result.stdout


def test_the_old_rate_key_in_a_dotenv_file_fails_at_import(tmp_path: pathlib.Path) -> None:
    (tmp_path / ".env").write_text("KALSHI_TIER_RPS=10\n")

    result = run_child(full_env(), IMPORT_CODE, tmp_path)

    assert result.returncode != 0, result.stdout
    assert "kalshi_tier_rps" in result.stderr, result.stderr
    assert "ValidationError" in result.stderr, result.stderr


def test_settings_surface_holds_a_path_not_key_material() -> None:
    from pme.platform.settings import settings

    dumped = settings.model_dump_json()

    assert "BEGIN" not in dumped
    assert "PRIVATE KEY" not in dumped
    assert isinstance(settings.kalshi_private_key_path, pathlib.Path)
    as_json = f'"kalshi_private_key_path":"{settings.kalshi_private_key_path}"'
    assert as_json in dumped, dumped
