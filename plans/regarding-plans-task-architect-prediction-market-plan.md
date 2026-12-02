# Phase 1 + Phase 2 — Scaffold and Platform Foundations

## Goal

Build the repository scaffold and the platform layer that Phases 3 to 30 run on: a `uv` project with mechanically enforced module boundaries, one typed configuration object, one JSON log shape, one metrics endpoint, and a local stack of Postgres, Redis and object storage with a backup and a restore drill that has actually run.

Scope is anchor Phase 1 (line 507) and Phase 2 (line 521) only. No contract models, no schema, no venue adapter, no matcher, no pricing: those are Phase 3 and later. The anchor's acceptance text for both phases is the definition of done, and every check below names the anchor line it proves.

Owning document: `plans/task-architect-prediction-market-mispricing-engi-plan.md`. Where this plan and the anchor disagree, the anchor wins and the disagreement is listed in Decisions as errata to fold back into it.

## Decisions

1. **Infra acceptance runs as a CI job, not on this host.**

   Anchor line 540 requires `docker compose up -d` to exit 0 with every service `healthy` within 90 s and `promtool check rules` to parse; line 543 requires the restore drill. This machine has no `docker`, no `docker compose` and no `promtool` on PATH (verified).

   The requirement is met verbatim on an `ubuntu-latest` runner where compose v2 ships preinstalled. `deploy/backup.md` states the local path and names a container runtime as a human prerequisite. Cost: a broken compose file surfaces 3 to 5 minutes into a CI run instead of instantly.

   Alternative rejected: a pre-task installing a runtime. A repo agent cannot install Docker Desktop, and it would block all of Phase 2 behind a manual step.

2. **SeaweedFS 4.56 is the dev object store. MinIO and Garage are both out.**

   Anchor D-09 (line 185) already records MinIO CE as source-only with an archived repo. Research confirms the relicensing and leaves image availability unverified.

   Garage fails a hard requirement: its S3 compatibility page lists object versioning and `Object Lock` as not implemented, and the v3.0.0 beta does not add versioning. Anchor line 442 requires bucket versioning plus object-lock on the bronze prefix, so Garage cannot satisfy the anchor in dev or prod.

   SeaweedFS added object versioning and Object Lock (GOVERNANCE and COMPLIANCE modes, legal hold, WORM) in 3.94. Keep the plain S3 API behind `S3_ENDPOINT_URL` with path-style addressing so the swap D-09 promises stays open.

3. **`app.add_route("/metrics", make_asgi_app())`, not `app.mount`.**

   Anchor lines 432 and 523 claim `add_route` raises `TypeError` on `prometheus-client` 0.26.0. That is stale: `prometheus_client/asgi.py` now returns an `_ASGIApp` wrapper built so `add_route` serves the exact path, and the wrapper's docstring cites the `mount` trailing-slash redirect as its reason to exist.

   `mount` makes `/metrics` answer 307 to `/metrics/`, which a scraper configured with `metrics_path: /metrics` does not follow. Errata for the user; this plan does not edit the anchor.

4. **Python floor is 3.11 and the pinned interpreter is 3.11.**

   Anchor line 509 says Python 3.11+. The dev host carries 3.13.3, which would leave the floor untested. `requires-python = ">=3.11"` plus `.python-version` at `3.11` makes the claimed floor the thing that runs, and `uv` downloads it. `pydantic-settings` 2.16.0 dropped 3.10, so 3.11 is also the library floor. One interpreter, no CI matrix.

5. **pgBackRest lives inside a thin Postgres image.**

   `archive_command = 'pgbackrest --stanza=... archive-push %p'` runs as a child of the postmaster, so the binary must be in that container. `deploy/Dockerfile.postgres` is `FROM postgres:17.12` plus the PGDG package. `archive_mode = on` needs a restart, so it is set in `conf.d` before first start rather than through `ALTER SYSTEM`. Rejected: a sidecar sharing PGDATA, which gives two writers of one data directory.

6. **"Fails at import" is proved with a subprocess, never `importlib.reload`.**

   A module whose import raised leaves `sys.modules` poisoned for the rest of the session, and the platform tests import `pme.platform.settings` themselves. Each case runs `python -c "import pme.platform.settings"` in a child with a scrubbed environment. Collection never sees a bad environment.

7. **The planted import violation is proved with a shadow package tree on `PYTHONPATH`, not by editing `src/`.**

   `import-linter` resolves `pme.*` through `sys.path`, so the test writes 14 empty `__init__.py` files mirroring the layer paths in `tmp_path`, gives `pme/pricing/__init__.py` a `from pme.venues.kalshi import ...`, and runs the real `.importlinter` with `cwd=tmp_path`.

   The test asserts both directions: clean tree exits 0, shadow tree exits 1 with the contract name in stderr. A test that only proves failure passes when the config is broken the other way.

8. **`pricing` purity is not expressible in `import-linter`, and this plan does not pretend otherwise.**

   A `layers` contract permits every downward import, so the third `forbidden` contract below enforces import-graph purity only. Arithmetic purity, meaning no `float` and `Fraction` for fee division per D-02, needs an AST test over `src/pme/pricing/*.py`. That test has no subject until Phase 3 writes the module, so it is recorded in Remaining rather than promised here.

9. **Grafana and Toxiproxy are not in this stack.**

   No dashboard exists before Phase 30 and no chaos drill before Phase 30, so both are dead containers today. Anchor line 527 names Grafana in the stack; it arrives with the first board, owner `devops` at Phase 18.

## Tasks

1. **Project skeleton and toolchain** — owner `devops`, size S.

   Files: `pyproject.toml`, `uv.lock`, `.python-version`, `src/pme/__init__.py`, plus `__init__.py` for `contracts`, `platform`, `venues`, `venues/kalshi`, `venues/polymarket`, `bronze`, `identity`, `book`, `store`, `matcher`, `pricing`, `opportunity`, `backtest`, `api`, `orchestration`; `.gitignore` gains `data/` and `*.parquet`.

   `pyproject.toml` uses `build-backend = "uv_build"`, `requires-python = ">=3.11"`, PEP 735 `[dependency-groups]` split into `dev`/`test`/`lint`/`types`, `default-groups = ["dev"]`, and config for ruff, mypy strict over `src`, and pytest with `testpaths = ["tests"]`.

   The 15 `__init__.py` files are load-bearing: `import-linter` fails a contract whose layer entry is not importable (task 2).

   Dependencies: `pydantic`, `pydantic-settings`, `fastapi`, `uvicorn`, `structlog`, `prometheus-client`, `psycopg[binary]`, `redis`, `httpx`. No `polars`, `duckdb` or `dagster` yet: nothing in Phases 1 to 2 imports them, and `psycopg[binary]` already exercises anchor line 516's "C extension missing on CI" scenario.

   Check: `uv sync --frozen` then `uv run python -c "import pme.pricing, pme.venues.kalshi, pme.api"` exits 0; `uv run ruff check .` exits 0; `uv lock && git diff --exit-code uv.lock` clean.

   Read first: `agent-docs/architect/stack/infrastructure-auth-and-observability.md`, `agent-docs/backend/architecture/service-boundaries.md`.

2. **Import boundaries** — owner `devops`, size S. Gated by task 1. `qa` reviews the test mechanics.

   Files: `.importlinter`, `tests/architecture/test_import_contract.py`, `tests/architecture/test_contract_covers_modules.py`.

   The contract, in full:
   ```toml
   [importlinter]
   root_package = pme

   [[importlinter.contracts]]
   name = "pme import layers"
   type = "layers"
   layers = [
       "pme.api | pme.orchestration",
       "pme.backtest | pme.opportunity",
       "pme.matcher | pme.pricing",
       "pme.identity | pme.book | pme.bronze",
       "pme.venues.kalshi | pme.venues.polymarket | pme.store",
       "pme.contracts | pme.platform",
   ]

   [[importlinter.contracts]]
   name = "api must not import pricing"
   type = "forbidden"
   source_modules = ["pme.api"]
   forbidden_modules = ["pme.pricing"]
   allow_indirect_imports = true

   [[importlinter.contracts]]
   name = "pricing imports contracts only"
   type = "forbidden"
   source_modules = ["pme.pricing"]
   forbidden_modules = [
       "pme.platform", "pme.venues", "pme.bronze", "pme.identity", "pme.book",
       "pme.store", "pme.matcher", "pme.opportunity", "pme.backtest",
       "pme.api", "pme.orchestration",
   ]
   allow_indirect_imports = true
   ```

   `|` marks independent siblings: neither may import the other. Order is highest to lowest, so a line may import every line below it and nothing above it.

   `allow_indirect_imports = true` on both forbidden contracts is required, or `api -> store -> pricing` trips a rule nobody violated directly.

   `pme.store` sits beside the venue adapters because neither imports the other: Phase 6's "Depends on P5" is build order, not an import edge. If a later phase needs `venues -> store`, it amends this file, which is the point of having one.

   Check: `uv run lint-imports` exits 0 on the real tree; `uv run pytest tests/architecture -q` passes 3 tests — clean tree exits 0, shadow tree exits 1 naming the contract, and every `src/pme/*/` directory appears in `.importlinter`. The third stops a future module escaping the contract, the hole a `__init__.py`-only tree leaves.

   Read first: `agent-docs/architect/design/domain-boundaries-and-modularity.md`, `agent-docs/qa/automation/assertions-oracles-and-snapshots.md`.

3. **CI and pre-commit** — owner `devops`, size S. Gated by task 2.

   Files: `.github/workflows/ci.yml`, `.pre-commit-config.yaml`, `tests/conftest.py`.

   CI triggers on `main` push and every pull request, with four jobs: `lint` (ruff format check, ruff check), `types` (`mypy src`), `imports` (`lint-imports`), `test` (`pytest`). The test job uses `postgres:17.12-trixie` and `redis:8.12.0-trixie` service containers whose `--health-cmd` options gate the job, and runs `actions/checkout@v7.0.1`, `astral-sh/setup-uv@v9.0.0` with `enable-cache: true`, `uv python install`, `uv sync --frozen`. Pin actions by SHA and images by digest (anchor line 438).

   `tests/conftest.py` provides the environment fixture and an auto-skip guard: integration tests skip when a 300 ms TCP probe to Postgres and Redis fails, so `uv run pytest` passes on a fresh clone with no containers (anchor line 517). It must not instantiate `Settings()` at import.

   Check: the workflow run on the first pushed branch shows all four jobs green (anchor line 514); `uv run pytest` exits 0 locally with no containers.

   Read first: `agent-docs/qa/automation/ci-pipelines-and-coverage.md`, `agent-docs/qa/automation/suite-architecture-and-fixtures.md`.

4. **Typed settings** — owner `devops`, parallel with task 2 once task 1 lands. `qa` reviews the subprocess tests.

   Files: `src/pme/platform/settings.py`, `tests/platform/_env.py`, `tests/platform/test_settings.py`, `.env.example`.

   `Settings(BaseSettings)` with `SettingsConfigDict(env_file=".env", extra="forbid")`, instantiated at module scope so a missing field kills the process at import. Every name from anchor lines 527 to 533 is a field.

   Four settings refuse to default, per anchor line 535, because a silent default produces a wrong number instead of a crash. Reconcile the exact set against lines 530 and 535 before coding: line 530 fixes Polymarket conflation at 0, so `CONFLATION_INTERVAL_MS_POLYMARKET = 0` is a declared default and the four fail-closed fields are `CONFLATION_INTERVAL_MS_KALSHI`, `LADDER_CLIP_MICROS`, `LADDER_CLIP_BASIS` and `FILL_RISK_MICROS`, with `OPPORTUNITY_DECAY_FLOOR_MICROS` the fifth candidate to confirm against line 535's own list.

   `KALSHI_PRIVATE_KEY_PATH` is a path only. The key material is read at use and never stored in `Settings`, so it cannot reach a log through `repr` or `model_dump`.

   Check: `uv run pytest tests/platform -q -k settings` passes. One test per fail-closed field, each deleting that key from the scrubbed child environment and asserting non-zero exit, the field name in stderr, and `ValidationError` in stderr (Decision 6). Plus one test asserting a fully populated environment constructs.

   Read first: `agent-docs/backend/operations/observability-and-config.md`, `agent-docs/backend/security/secrets-and-cryptography.md`.

5. **Structured logging with redaction** — owner `devops`, follows task 4.

   Files: `src/pme/platform/logging.py`, `tests/platform/test_logging_redaction.py`.

   Processor chain: `merge_contextvars` first, then `add_log_level`, `add_logger_name`, `TimeStamper(fmt="iso", utc=True)`, the redaction processor, then `ProcessorFormatter.wrap_for_formatter`. A `logging.StreamHandler` formatted by `ProcessorFormatter` with `foreign_pre_chain` set to the same list, so uvicorn and stdlib records render as JSON too; clear uvicorn's own handlers and set `propagate = True`.

   The redaction processor is a small function placed before the renderer. It masks any key in a fixed secret-key set and any value exposing `get_secret_value()`. A `SecretStr` alone is insufficient: it does not protect `json.dumps` and does nothing for a signature header passed as a plain string.

   Context fields the anchor requires on every line (line 430): `venue`, `market_id`, `conn_epoch`, `seq`, `run_id`, `trace_id`.

   Check: `uv run pytest tests/platform/test_logging_redaction.py -q` passes. A record bound with a `KALSHI-ACCESS-SIGNATURE` key and a `SecretStr` value renders as JSON with both masked and the raw value absent from the captured output; a `logging.getLogger("uvicorn.error").info(...)` record renders as JSON through the same chain (anchor line 541).

6. **Metrics and probes** — owner `devops`, follows task 4. Size S.

   Files: `src/pme/platform/metrics.py`, `src/pme/api/app.py`, `tests/platform/test_metrics.py`, `tests/platform/test_api.py`.

   `metrics.py` exposes `start_http_server(port)` for standalone processes and `make_asgi_app()` for the API, and declares the registry with the metric names that already carry an SLO or alert (anchor lines 412 to 428). Declare a metric only with a rule that reads it, per line 412.

   `api/app.py` serves `/metrics` through `app.add_route` per Decision 3, plus `/healthz` (process up) and `/readyz` (Postgres and Redis reachable, 503 when not).

   Check: `uv run pytest tests/platform -q -k "metrics or api"` passes. `TestClient(app).get("/metrics")` returns 200 with a `text/plain` content-type and a body containing `python_info`; `/metrics` returns 200 rather than 307, the regression Decision 3 exists to prevent; `/readyz` returns 503 with no containers up and 200 with them.

7. **Clock and retry primitives** — owner `devops`, parallel with tasks 5 and 6.

   Files: `src/pme/platform/clock.py`, `src/pme/platform/retry.py`, `tests/platform/test_retry.py`.

   `clock.py` supplies an injectable monotonic clock and a wall clock, because D-07's age gates are untestable against `time.time()`.

   `retry.py` is a bounded backoff policy with full jitter that honours `Retry-After` when present and proceeds without it when absent. Kalshi's 429 carries none (anchor line 53), so a policy that requires the header hangs.

   Check: `uv run pytest tests/platform/test_retry.py -q` passes. Retries stop at the attempt cap, delay spreads across the jitter range with a seeded RNG, and a 429 with no `Retry-After` still retries.

8. **Local stack** — owner `devops`, parallel with tasks 5 to 7.

   Files: `docker-compose.yml`, `deploy/Dockerfile.postgres`, `deploy/pgbackrest.conf`, `deploy/postgres-archive.conf`, `deploy/prometheus.yml`, `deploy/seaweedfs/s3.json`, `deploy/backup.sh`, `deploy/restore_drill.sh`, `deploy/backup.md`, `docs/runbooks/restore.md`. Image pins by digest.

   Services, each with a healthcheck so `--wait` can gate:
   - `postgres`, built from `deploy/Dockerfile.postgres` (`FROM postgres:17.12`, PGDG `pgbackrest`, configs into `conf.d`), healthcheck `pg_isready -U postgres -d pme`;
   - `redis:8.12.0-trixie` with `command: [redis-server, --appendonly, yes, --appendfsync, everysec, --maxmemory-policy, noeviction]` (anchor line 523), healthcheck `redis-cli ping`, no published port outside the compose network;
   - `seaweedfs:4.56` running the S3 gateway with a bronze bucket, healthcheck on the master status endpoint;
   - `prom/prometheus:v3.5.0` with `deploy/prometheus.yml` loading `deploy/alerts.yml`, healthcheck on `/-/ready`.

   Check: the task 10 CI job only. Locally the sole assertion available is `docker compose config -q`.

   Read first: `agent-docs/architect/resilience-security/high-availability-and-disaster-recovery.md`.

9. **Backup, restore drill, alert rules** — owner `devops`, follows task 8.

   Files: `deploy/alerts.yml`, `deploy/backup.sh`, `deploy/restore_drill.sh`, `deploy/pgbackrest.conf`, `deploy/backup.md`, `docs/runbooks/restore.md`.

   `alerts.yml` carries one rule per SLO from anchor lines 453 to 459 (five) plus the two gap alerts from line 430 — `seq_gap_total` any increase in 5 min, and `dlq_depth > 0` for 1 h. Seven rules, each naming its SLO or its gap.

   `backup.sh` runs `pgbackrest --stanza=main --type=full` and is the nightly entry point. `pgbackrest.conf` points `repo1` at the object store with `repo1-retention-full=7` per anchor line 442.

   `restore_drill.sh` is the anchor line 540 drill. No schema exists to restore yet, so the drill creates its own subject: `CREATE TABLE restore_probe(n int)`, insert 5000 rows, take a full backup, `pgbackrest --pg1-path=/tmp/restore-$$ --delta restore`, start a scratch cluster on port 55433 against that path, assert `SELECT count(*) FROM restore_probe` equals 5000, tear down.

   `deploy/backup.md` records the RPO, the schedule, the destination and the retention, and states that a container runtime is a prerequisite (Decision 1).

   Check: `promtool check rules deploy/alerts.yml` prints a success line; `deploy/restore_drill.sh` exits 0 and prints the asserted count. Both run in CI per task 10.

10. **CI infrastructure job** — owner `devops`, gated by tasks 3 and 9.

    Files: appends one `infra` job to `.github/workflows/ci.yml`.

    Steps: build the Postgres image, `docker compose up -d --wait --wait-timeout 90`, assert four lines containing `healthy` from `docker compose ps --format '{{.Name}} {{.Health}}'`, run `promtool check rules` through the Prometheus image, then `deploy/restore_drill.sh`.

    Use the plain template rather than `--format json`: compose v2 changed whether the JSON form emits an array or one object per line, and the template keeps the anchor's meaning without a parser.

    Assert the four `healthy` lines rather than the exit code of `up -d`, which returns 0 even when a container crash-loops after start.

    Check: the `infra` job green, which satisfies anchor lines 540 and 543 in full.

11. **Close-out: documented dev path and errata record** — owner `devops`, last.

    Files: `README.md`.

    Replace the two README lines saying there is no code with the dev path (`docker compose up -d`, `uv sync`, `uv run pytest`, `uv run lint-imports`) and a pointer to `docs/runbooks/restore.md`. Record Decisions 2, 3 and 4 under a short "Deviations from the design plan" heading so the anchor's D-09 and line 432 can be corrected by their owner.

    Check: a reader following the README on a host with a container runtime reaches a green `uv run pytest` in under 10 minutes.

## Dependencies

```
T1  ──┬── T2 ── T3 ──────────────┐
      ├── T4 ──┬── T5 ── T6      │
      │        └── T7            ├── T11
      └──────────────── T8 ── T9 ─┴── T10
```

T2, T4 and T8 start together once T1 lands and own disjoint files. T5, T6 and T7 follow T4 because they need the setting names. T8 to T10 form the infrastructure chain and touch nothing under `src/`, so they run alongside T5 to T7. T10 edits `ci.yml`, which T3 owns, so it is strictly after T3 — cheap, because T3 finishes first.

Every acceptance check except four runs locally with no containers: `uv sync`, `ruff`, `mypy`, `lint-imports`, the architecture tests, the settings subprocess tests, the logging test, the metrics and probe tests. The four that need CI are the compose health assertion, `promtool check rules`, the restore drill, and the whole-workflow green run.

| Task | Owner | Reads before starting |
|---|---|---|
| T1, T3, T8, T9, T10, T11 | `devops` | `agent-docs/architect/stack/infrastructure-auth-and-observability.md`, `agent-docs/backend/operations/observability-and-config.md`, `agent-docs/backend/security/secrets-and-cryptography.md` |
| T2 | `devops`, reviewed by `qa` | `agent-docs/architect/design/domain-boundaries-and-modularity.md`, `agent-docs/qa/automation/assertions-oracles-and-snapshots.md` |
| T4, T5, T6, T7 | `devops`, reviewed by `qa` for T4 | `agent-docs/backend/architecture/error-handling-and-logging.md`, `agent-docs/qa/methodology/test-design-techniques.md`, `agent-docs/qa/automation/ci-pipelines-and-coverage.md` |

## Done

- `uv run pytest`, `uv run lint-imports` and `uv run mypy src` all exit 0 on a fresh clone with no containers running (anchor line 517).
- A planted `from pme.venues.kalshi import ...` inside `pme.pricing` fails `lint-imports`, proved in both directions by `tests/architecture` (anchor line 514).
- Every fail-closed setting raises at import and names its field (anchor lines 535, 540).
- `/metrics` answers 200 with exposition text and no redirect; `/healthz` and `/readyz` exist (anchor line 540).
- Logs are JSON with the six context fields, and a signature never survives to the sink (anchor lines 430, 541).
- CI's `infra` job proves compose healthy within 90 s, `alerts.yml` parses under `promtool`, and the restore drill returns the backup-time row count (anchor lines 540, 543).

## Remaining

1. ADRs 0001 to 0007 are Phase 3's; `architect` authors them (anchor line 550). This plan creates no `docs/adr/`.
2. The `pricing` AST test banning `float` belongs to Phase 3, when the module has a body (Decision 8).
3. Grafana, Toxiproxy and the chaos drills are Phase 18 and Phase 30, owner `devops`.
4. `polars`, `duckdb` and `dagster` are unpinned deliberately. Add each in the phase that first imports it.
5. Branch protection on `main` with `ci` as a required check, before the second push. This is a repository setting, not a file.
6. `tests/venues/polymarket/fixtures/_provenance.yaml` records that a Kalshi market, event page, order book, candlestick window and one error status are still missing. Those are Phase 6 captures, unchanged by this plan.

## Blockers

1. **No container runtime on the dev host.** `docker`, `docker compose`, `promtool` and `pgbackrest` are all absent. Tasks 8 to 10 are written against CI, so nothing is stuck, but a local `docker compose up` cannot be demonstrated until someone installs Docker Desktop or Podman. That unblocks the local path in `deploy/backup.md` and the task 11 time estimate.

2. **Local `main` is ahead of `origin/main`** (`cd4c055` against `891479c`), so the first push carries commits that never ran CI. Review `git log --oneline origin/main..main` before pushing, and treat the first `ci` run as part of task 3's acceptance.

3. **Anchor lines 432 and 523 are stale on `prometheus-client` 0.26.0**, and **D-09's dev S3 default cannot be MinIO or Garage.** Both are resolved here by Decision 2 and Decision 3. The anchor still needs the correction, and only its owner should make it.
