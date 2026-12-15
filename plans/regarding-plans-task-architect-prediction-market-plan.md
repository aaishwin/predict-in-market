# Phase 9 — Identity resolution implementation plan

## Goal

Populate `venue_series`, `venue_event`, `market` and `outcome` for both venues from the REST discovery payloads P8 captures, with `group_role`, `group_cardinality` and `group_semantics` resolved per market so the H1 and H5 matcher gates read stored fields. Resolvable markets yield typed canonical rows; the rest yield a typed `IdentityReason` and write nothing. `market_version` stays untouched; P10 owns it.

## Decisions

1. **Identity runs inside the ingest cycle after the markets and events walks complete.** `run_cycle` in `ingest/kalshi_rest.py` and `ingest/polymarket_rest.py` tees markets, events and series frames into a recording writer, then hands them to `identity.resolver` and the store writer.

2. **No bronze-reading replay step in P9.** Reading bronze needs a Parquet reader that does not exist and duplicates P10's DLQ replay; the in-process tee costs one list of raw frames per cycle.

3. **Shared records live in `contracts/identity.py`.** `.importlinter` puts `identity` above `store`, so the store writer cannot import identity records. `ReasonCode` stays untouched (closed by the 2026-12-14 amendment); `IdentityReason` is a new `StrEnum` in contracts.

4. **Migration 0005 adds identity columns only.**

   - `venue_event`: `enable_neg_risk`, `neg_risk_augmented`, `mutually_exclusive` (boolean, null), `collateral_return_type` (text, null).
   - `market`: `venue_event_id`, `question_id`, `neg_risk_market_id`, `neg_risk_request_id` (text, null), `group_cardinality` (integer, not null, default `1`), `group_semantics` (text, not null, default `'independent'`, check on `GroupSemantics`).
   - `market` check: `(group_role = 'WHOLE' AND group_cardinality = 1) OR (group_role = 'MEMBER' AND group_cardinality >= 2)`.
   - `outcome.condition_id` already exists and carries the Polymarket condition id.

5. **P9 writes no `market_version` row.** `claim_hash` is built from `ClaimFields.subject`, which is P10's clause extraction; any P9 value would be a placeholder P10 must rewrite. P9 asserts `market_version` stays empty and leaves `store/market_version.py` to P10.

6. **`market_id = f"{venue}:{venue_market_id}"`.** Upserts use the existing natural keys (`uq_market_venue_venue_market_id`, `pk_outcome`, `pk_venue_event`, `pk_venue_series`); no payload hash is a dedupe key.

7. **`market_type` is normalised in identity, not in the adapters.** P7 tests pin Polymarket's raw `"normal"` value; identity maps `"normal"` or absent to `"binary"`. Kalshi `scalar` and combos (`mve_collection_ticker` set; combos carry `market_type: binary`) become typed unresolved rows, so stored `market` rows are binary only.

8. **Group rules.** The event payload from the same cycle is the only source of membership and cardinality.

   - Polymarket: `enableNegRisk` on the event or `negRisk` on the market gives `MEMBER`, `one_yes`, cardinality = event market count. Otherwise an event with more than one market gives `MEMBER`, `independent`, event market count; a single-market market gives `WHOLE`, `independent`, 1.
   - Kalshi: `collateral_return_type == "MECNET"` or `mutually_exclusive` true on the event gives `MEMBER`, `one_yes`, cardinality = event market count. Otherwise an event with more than one market gives `MEMBER`, `independent`, event market count; a single-market event gives `WHOLE`, `independent`, 1.

9. **Venue fields are stored verbatim and never keyed.** `negRiskRequestID` has no documented meaning and was per-market in a 2026-12-15 probe; `questionID` and `negRiskMarketID` have no documented uniqueness guarantee. All three are nullable text columns.

10. **Cardinality is a snapshot on `market`.** A change between cycles updates the market row on upsert; H5 compares current values. Versioned group history arrives with P10's `market_version`.

11. **Unresolved reasons are returned typed, not persisted.** `pipeline_check.degraded_reason` has no structure for per-reason counts and P10 owns dead letters; tests assert counts per reason on fixtures.

12. **Acceptance uses recorded fixtures, not live network tests.** The repo has no live-network lane; the 200-market sample per venue is captured once into `tests/identity/fixtures/` with `_provenance.yaml` entries, matching the existing venue fixture pattern.

## Tasks

1. **Migration 0005 and schema columns** — owner `database`.

   - Files: `alembic/versions/0005_identity_columns.py`, `src/pme/store/schema.py`, `tests/store/test_schema.py`, `tests/store/test_migrations.py`.
   - Adds the columns and constraints in Decision 4; updates the pinned table, enum-column and literal-column lists in `tests/store/test_schema.py`.
   - Check: `uv run alembic upgrade head && uv run alembic downgrade 0004 && uv run alembic upgrade head`, then `uv run pytest tests/store` with Postgres up.
   - Read: `modeling/schema-patterns.md`, `modeling/data-types-and-integrity.md`, `migrations/schema-evolution-and-migrations.md`.

2. **Identity contracts** — owner `backend`.

   - Files: `src/pme/contracts/identity.py`, `tests/contracts/test_identity.py`.
   - `IdentityReason` (`SCALAR_MARKET`, `COMBO_MARKET`, `OUTCOMES_NOT_BINARY`, `TOKEN_IDS_MISSING`, `TOKEN_IDS_INVALID`, `EVENT_UNKNOWN`, `MULTI_EVENT_MEMBER`, `TOKEN_ID_CONFLICT`).
   - Frozen `MarketIdentity` (venue, venue_market_id, market_id, venue_event_id, venue_series_id, market_type, group_role, group_cardinality, group_semantics, status, question_id, neg_risk_market_id, neg_risk_request_id, outcomes), frozen `UnresolvedIdentity`, `IdentityBatch`.
   - Validator ties `WHOLE` to cardinality 1 and `MEMBER` to cardinality >= 2.
   - Check: `uv run pytest tests/contracts tests/architecture`.

3. **Pure venue identity resolvers and group rules** — owner `backend`.

   - Files: `src/pme/identity/polymarket.py`, `src/pme/identity/kalshi.py`, `src/pme/identity/groups.py`, `tests/identity/test_polymarket.py`, `tests/identity/test_kalshi.py`, `tests/identity/test_groups.py`.
   - Polymarket: decode the `outcomes` JSON string, require exactly two labels (`OUTCOMES_NOT_BINARY`); select the token field by `version` through `token_version` and `token_pair` in `venues/polymarket/parse_market.py`; absent or null selected key gives `TOKEN_IDS_MISSING`, malformed gives `TOKEN_IDS_INVALID`; status through that module's `market_status`; `conditionId` onto both outcome rows.
   - Kalshi: `market_type == "scalar"` gives `SCALAR_MARKET`; `mve_collection_ticker` set gives `COMBO_MARKET`; status through `kalshi_status`; fixed YES/NO labels with null `token_id` and `condition_id`.
   - `groups.py` holds the one shared derivation from event flags and event member count to `(group_role, group_cardinality, group_semantics)`.
   - Check: `uv run pytest tests/identity -m "not integration"` and `uv run mypy src`.

4. **Resolver joining walks into a batch** — owner `backend`.

   - Files: `src/pme/identity/resolver.py`, `tests/identity/test_resolver.py`.
   - `resolve(venue, frames) -> IdentityBatch` decodes the markets, events and series frames and builds the event-to-member map from the events frames.
   - `EVENT_UNKNOWN` when no event carries the market; `MULTI_EVENT_MEMBER` when more than one does; `TOKEN_ID_CONFLICT` when two markets in the batch claim one token id; repeated `venue_market_id` in one walk collapses to the last payload.
   - A degraded or incomplete walk resolves nothing.
   - Check: `uv run pytest tests/identity -m "not integration"`.

5. **Store writers** — owner `backend`.

   - Files: `src/pme/store/market.py`, `src/pme/store/outcome.py`, `tests/identity/test_store.py`.
   - Modules follow `store/ingest_checkpoint.py`: module-level SQL constants, caller-owned `psycopg.Connection`, `dict_row`, `ON CONFLICT ... DO UPDATE`.
   - `write_identity(conn, batch)` writes `venue_series`, `venue_event`, `market` and `outcome` in one transaction. A `token_id` already owned by another market returns that market as `TOKEN_ID_CONFLICT` and skips it instead of raising.
   - Check: `uv run pytest tests/identity/test_store.py -m integration` with Postgres up; runs one batch twice and asserts one `market` row per market, two `outcome` rows per market, zero `market_version` rows.
   - Read: `modeling/schema-patterns.md`, `querying/execution-plans-and-tuning.md`, `database-testing/integrity-and-transaction-testing.md`.

6. **Ingest hook and P8 test update** — owner `backend`.

   - Files: `src/pme/ingest/kalshi_rest.py`, `src/pme/ingest/polymarket_rest.py`, `tests/ingest/test_identity_pass.py`, `tests/ingest/test_acceptance.py`.
   - `run_cycle` gains an injected `on_canonical` sink; a recording `FrameWriter` wrapper tees markets, events and series frames while delegating `write_batch`. After the walks finish, the resolver runs once when the markets and events walks are both complete, and the sink receives the batch.
   - `serve()` wires the sink to `write_identity` on its cycle connection.
   - Rework `test_phase_8_writes_bronze_and_leaves_every_canonical_table_empty` into two tests: a cycle with no sink leaves canonical tables empty; a cycle with the store sink populates one row per market across two runs. An incomplete walk run asserts the pass runs zero times.
   - Check: `uv run pytest tests/ingest`.
   - Read: `architecture/service-boundaries.md`, `architecture/error-handling-and-logging.md`, `apis/input-validation-and-contracts.md`, `integrations/webhooks-and-data-ingestion.md`.

7. **Fixtures and acceptance proofs** — owner `qa`.

   - Files: `tests/identity/fixtures/` (with `_provenance.yaml`), `tests/identity/test_acceptance.py`, `tests/identity/test_provenance.py`.
   - Capture 200 active markets with their events and series per venue from the public endpoints. Add one fixture per shape: v1 and v2 token ids, v2 with `clobTokenIds: null`, negRisk event, MECNET event, combo with `mve_collection_ticker`, scalar market, a second poll with a changed cardinality.
   - Acceptance tests: at least 95% of each 200-market fixture resolves to an outcome pair with the rest counted by `IdentityReason`; both version fixtures resolve; negRisk event member count equals its group cardinality; a cardinality change between two polls updates the market row.
   - Check: `uv run pytest tests/identity tests/venues`.
   - Read: `methodology/test-design-techniques.md`, `automation/assertions-oracles-and-snapshots.md`, `database-testing/integrity-and-transaction-testing.md`.

8. **Docs and full gate** — owner `devops`.

   - Files: `REPO.md`.
   - Record the identity pass, its four canonical tables, the snapshot cardinality rule and the P10 boundary for `market_version`.
   - Check: `uv run ruff format --check . && uv run ruff check . && uv run mypy src && uv run lint-imports && uv run pytest` with Postgres and Redis up.

## Dependencies

- P8 is done; P9 starts from the existing pollers, `RawFrame` stream and 13-table schema.
- Task order: 1 -> 2 -> 3 -> 4 -> 5 -> 6 -> 7 -> 8. Task 5 needs task 1; task 6 needs tasks 4 and 5; task 7 can start once task 4 lands.
- No new Python dependency and no new import layer; `identity` is already declared in `.importlinter`.

## Done

- Migration 0005 is at head and `tests/store` passes against the scratch Postgres database.
- `identity.resolve` turns recorded Kalshi and Polymarket frames into resolved markets and typed unresolved reasons with no network access.
- A discovery cycle with the store sink writes `venue_series`, `venue_event`, `market` and `outcome` once per market across repeated runs, and writes no `market_version` row.
- Both 200-market fixtures clear the 95% outcome-pair bar; negRisk and MECNET group cardinality match their events; v1 and v2 token fixtures both resolve.
- `ruff`, `mypy`, `lint-imports` and `pytest` are green.

## Remaining

- P10 fills `market_version.claim_hash` and clauses, owns dead-letter persistence for unresolved payloads, and adds the replay command.
- P22 reads `group_role`, `group_cardinality`, `group_semantics` and `market_type` for H1 and H5; P9 stores no `market_link`.
- One live sample of a negRisk event at execution time should confirm the fixture member count matches `event.markets`; the 2026-12-15 probe showed `GET /markets?negRiskMarketID=` is unreliable, so cardinality comes from the event payload only.

## Blockers

- Confirm that P9 leaving `market_version` empty is acceptable in place of the master plan's "market, market_version and outcome are populated" wording. A `market_version` row needs a `claim_hash`, which needs P10's clause subject; the alternative is a placeholder hash P10 must overwrite.
- Confirm that unresolved reasons stay in-process (returned and asserted) instead of being persisted to `pipeline_check` or a table in P9.
- Two old fixture facts to re-check while capturing fixtures: the 2026-12-15 probe did not reproduce the "events-nested market omits acceptingOrders" claim, and Kalshi's `strikes` field does not exist in the 3.40.0 spec. Neither is load-bearing for P9, but `Tradability.INCOMPLETE` and `read_strike` rest on them.
