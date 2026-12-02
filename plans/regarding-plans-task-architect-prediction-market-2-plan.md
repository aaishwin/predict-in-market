# Phase 3 — Canonical contracts, validators and the ADR set

## Goal

Ship `src/pme/contracts/` as the one typed vocabulary every later module imports, plus ADRs 0001–0007. Scope is the anchor's Phase 3 block, lines 547–568.

- Models: `MarketVersion`, `Outcome`, `BookLevel`, `BookView`, `BookDelta`, `Trade`, `Resolution`, `FeeSpec`, `MatchEvidence`, `EdgeLadder`, `PaperFill`.
- Enums: `status`, `reason_code`, `comparator`, `group_role`, `qty_basis`.
- Validators: price range, tick alignment, missing side to `None`, crossed flag, basis agreement, rung/status agreement.
- Also: seven ADRs, a hypothesis property suite, and one fixture per venue quirk.

Out of scope, by phase:

- Raw venue payload models and complement derivation: P6, P7.
- Raw→canonical adapters, dead-letter, `contract_probe`: P10.
- `BookDelta.apply` and the staleness machine: P14. The depth walk and the rungs' arithmetic: P25.
- SCD2 close-and-insert: P17. `docs/adr/0008`: P19.

Anchor acceptance (line 565) maps to tasks.

```text
property tests pass on generated books                      T5
absent side -> best_bid=None, status=INCOMPLETE, never 0     T5
crossed book flagged -> NOT_COMPUTED/CROSSED_BOOK            T5 + T9
every later module imports pme.contracts only                T10
quirk fixtures: bids only, best last, JSON strings, 69        T2, T4, T5, T6, T7
ADRs 0001-0007 with the anchor's fixed titles                T11, T12
```

## Decisions

**D1 · Flat package, eight modules, no subpackage.** Files: `src/pme/contracts/{__init__,enums,quantity,scalars,book,market,records,match,ladder}.py`. The architecture test asserts every directory under `src/pme/` appears in `.importlinter`; flat modules add none, so no edit there.

**D2 · `contracts` imports nothing from `pme` outside itself.** The layers block has `pme.contracts | pme.platform` on its lowest line, and `|` means independent siblings may not import each other. Every other package sits above, so an upward import is already forbidden. No guard test is needed.

**D3 · No metrics from `contracts`.** `contract_validation_failures_total{venue,reason_code}` exists in `pme.platform.metrics`, but `contracts → platform` is a forbidden sibling import. The caller increments it in P6, P7 and P10; contracts return a `Refusal` value.

**D4 · `QtyBasis` is declared twice, with a parity test.** `contracts.enums.QtyBasis` is canonical; `platform.settings.QtyBasis` keeps its own `Literal` because the sibling rule forbids sharing it. `tests/contracts/test_enums.py` asserts `get_args()` equality in both directions.

**D5 · Errata fixed here: `notional` becomes `notional_micros`.** Anchor lines 126 and 237 both say `notional_micros`; Phase 2 shipped `notional` in `src/pme/platform/settings.py:18`, `.env.example:28` and `README.md:70`. Three one-line edits, no behaviour change: `LADDER_CLIP_BASIS` is fail-closed and no test sets `notional`.

**D6 · `hypothesis` joins the `test` dependency group.** The only new dependency, and anchor line 566 requires the property suite. Floor `>=6.120`, locked by `uv lock`; CI keeps `uv sync --frozen`.

**D7 · Strict integers at the boundary, `Decimal` in one module.** Lax pydantic `int` accepts a string with a zero fractional part, so `"10.00"` becomes `10` silently and an `_fp` count string coerces with no quantum check. Canonical fields are `Annotated[int, Field(strict=True, ...)]`; every venue string goes through `parse_fixed` in `scalars.py`, which returns a checked `int` or a `Refusal`.

**D8 · Structural faults raise, observed states return a value.** Raising: price outside 0…1_000_000, `NOT_COMPUTED` carrying a value, `NOT_COMPUTED` with no reason, disagreeing `qty_basis` in one basket. Those are programmer errors and must fail a test.

**D9 · Returning: absent side, crossed book, unparseable price.** Each becomes `None` plus a status, or a `Refusal(reason, detail)`. Anchor line 552 and the scenario at 567 say a validator that raises inside a delta handler kills capture, so the delta path runs zero raising validators.

**D10 · Rungs are a fixed-length tuple, and negative values are legal.** `rungs: tuple[Rung, Rung, Rung, Rung, Rung]` deletes the arity validator. Worked example A yields `-980_900`, so a non-negative bound would reject the anchor's own oracle. `clip_micros` and `clip_basis` live on the row only, per anchor line 977.

**D11 · `claim_hash` lives in `pme.contracts.market`, not `pme.store`.** Deviation from the P17 file list, flagged. `pme.normalize` (P10) must hash without importing `store`, and `store` is a sibling of `venues`. The hash input is a `ClaimFields` model with no field for any excluded name, so exclusion is structural. The version rides in the string, `"v1:…"`, so re-canonicalising re-versions rather than silently re-hashing. P17 keeps the SCD2 semantics and calls this function.

**D12 · Five quirk fixtures, each with provenance.** Real bytes are sliced from `tests/venues/polymarket/fixtures/`: the 34-digit `outcomePrices` string, the `69` sentinel, the JSON-string arrays.

**D13 · Kalshi fixtures are doc-derived until P6.** No Kalshi capture exists in the repo, so each fixture is a minimal envelope encoding one anchor fact, stamped `kind: doc-derived` with that fact's line in `tests/contracts/fixtures/_provenance.yaml`. P6 and P7 replace them with recorded 200 bodies and delete the hand-built file rather than adjusting it.

**D14 · ADR form.** H1 title, then prose, then `**Status:** Accepted (2026-12-02)` and an `**Evidence:**` line — matching `docs/runbooks/restore.md` and `deploy/backup.md`, which have no frontmatter. Titles are the anchor's fixed list at 555–563 and are not renumbered. Text by `architect`, review by `backend`, per the owner line at 547.

**D15 · Fixtures prove value-level parsing, not adapter behaviour.** They feed the contract constructors and the `scalars`/`book` helpers directly. A canonical model is never built from a whole venue payload: Gamma `/markets` carries 91 keys and `extra="forbid"` would reject every real body.

## Tasks

**T1 · Add `hypothesis` to the test group** — owner `devops`, size S, after P2.

- Files: `pyproject.toml`, `uv.lock`.
- Do: `hypothesis>=6.120` in `[dependency-groups].test`. No marker, no addopts, no plugin.
- Check: `uv lock && uv sync --frozen`, then `uv run python -c "import hypothesis"` and `uv run pytest -q`.
- Read: `agent-docs/qa/methodology/fuzzing-property-and-mutation-testing.md`.

**T2 · `enums.py` plus the `notional_micros` errata** — owner `backend`, size S, after P2.

- Files: `src/pme/contracts/enums.py`, `tests/contracts/test_enums.py`, `src/pme/platform/settings.py`, `.env.example`.
- Do: one enum per closed set, each named distinctly, never a bare `Status`: `MarketStatus`, `BookStatus` (LIVE, RESYNCING, INCOMPLETE, STALE, CLOSED), `RungStatus` (COMPUTED, NOT_COMPUTED), `OpportunityState`, `Tier`, `Comparator`.
- Do: `GroupRole`, `GroupSemantics`, `Realization`, `BookSource`, `Decision`, `Unit`, `QtyBasis`.

- Do: `QtyBasis` carries `contract`, `share`, `notional_micros`; change `settings.QtyBasis` and the `.env.example` comment to match (D5).
- Do: `ReasonCode` is a `StrEnum` over the 29 names at anchor lines 379 and 383 — the 26 ladder codes plus `RULE_AMENDMENT`, `ENGINE_RESTART`, `DEADLINE_INFERRED`. `RULE_AMENDED` (rung) and `RULE_AMENDMENT` (opportunity event) stay separate members.
- Check: `uv run pytest tests/contracts/test_enums.py tests/platform -q` passes.

- Check: the test asserts set equality against a literal 29-name tuple, `get_args(QtyBasis) == get_args(settings.QtyBasis)`, and every value matching `^[A-Z][A-Z_]+$` so it is a legal metric label.
- Read: `agent-docs/backend/architecture/service-boundaries.md`, `agent-docs/modeling/data-types-and-integrity.md`.

**T3 · `quantity.py`: the number object and the refusal value** — owner `backend`, size S, after T2.

- Files: `src/pme/contracts/quantity.py`, `tests/contracts/test_quantity.py`.
- Do: `Quantified(value: int, unit: Unit, qty_basis: QtyBasis)`, frozen, `extra="forbid"`. `Refusal(reason: ReasonCode, detail: str)` with `detail` non-empty after strip.
- Do: `assert_same_basis(*quantities)` raises `BasketBasisMismatch`, a `ValueError` subclass, when bases disagree after conversion (anchor line 128).

- Check: `uv run pytest tests/contracts/test_quantity.py -q`. Blank `detail` raises; mixed `contract`/`share` legs raise; `contract`/`contract` passes.
- Check: property — `Quantified` round-trips through `model_dump`/`model_validate` unchanged, with `st.integers(0, 1_000_000)` and `st.sampled_from(QtyBasis)`.
- Read: `agent-docs/modeling/data-types-and-integrity.md`.

**T4 · `scalars.py`: the signed-string boundary** — owner `backend`, size S, after T1, T2, T3.

- Files: `src/pme/contracts/scalars.py`, `tests/contracts/test_scalars.py`, `tests/contracts/fixtures/gamma_price_34dp.json`, `tests/contracts/fixtures/_provenance.yaml`.
- Do: `parse_fixed(text, quantum) -> int | Refusal` reads `Decimal(text)`, rejects NaN, Inf and blank, and requires `d * quantum` integral.
- Do: `parse_price_micros(text)` returns `Refusal(PRICE_BELOW_TICK)` for `0 < d < 5e-7`, so a positive price never becomes `0`; a failed quantum test returns `TICK_OFF_GRID`.

- Do: `parse_count_micros(text, *, signed=False)` for `_fp` (2 dp) and `delta_fp`.
- Do: `parse_venue_float(value) -> int` handles the three float-typed spec fields — `/prices-history.p`, `floor_strike`/`cap_strike`, `/v2/resolutions.final_price` — with `ROUND_HALF_EVEN`, stated at the boundary.
- Check: `uv run pytest tests/contracts/test_scalars.py -q`. `parse_fixed("10.00", 100)` is `1000` while a strict `int` field rejects `"10.00"`. The 34-digit fixture yields `PRICE_BELOW_TICK`. `"0.42"` yields `420_000`. `"-54.00"` counts yield `-5400`. `"nan"`, `"inf"` and `""` refuse.

- Check: property — `st.integers(0, 1_000_000)` renders to a 6 dp string and parses back equal at `quantum=1_000_000`; `st.decimals(min_value=0, max_value=1, places=6, allow_nan=False)` never yields `0`.
- Read: `agent-docs/modeling/data-types-and-integrity.md`, `agent-docs/apis/input-validation-and-contracts.md`.

**T5 · `book.py`, the book property suite, the side-ordering fixtures** — owner `backend`, size M, after T2, T3, T4.

- Files: `src/pme/contracts/book.py`, `tests/contracts/test_book.py`, `tests/contracts/fixtures/kalshi_orderbook_bids_only.json`, `tests/contracts/fixtures/kalshi_orderbook_empty_side.json`.
- Do: `BookLevel(price_micros, qty_micros, qty_basis)`.
- Do: `BookView(venue, market_id, status, best_bid, best_ask, levels_bid, levels_ask, seq_or_hash, ts_exchange_ms, ts_recv_ms, age_ms, age_basis, crossed, source, reason)`.
- Do: `BookDelta(...)` carries the shape only. No `apply`, no state machine: P14 owns those, said in one comment line.

- Do: pure helpers. `normalize_best_first(levels, *, descending)`, `best(levels)`, `is_crossed(best_bid, best_ask)`, `assemble_view(...)`. An absent side yields `best_bid=None` and `status=INCOMPLETE`, never `0`.
- Check: `uv run pytest tests/contracts/test_book.py -q`. Properties: best is the maximum bid after normalization for both documented orders; normalization is idempotent; `best(())` is `None`; `is_crossed` is symmetric and true only when `best_bid >= best_ask`.
- Check: collections use `st.lists(level_strategy, max_size=50, unique_by=lambda l: l.price_micros)` over `st.integers(0, 1_000_000)`, with `deadline=None` only on the 50-level case.

- Check: negative tests. Both real Gamma fixtures still parse. The bids-only fixture takes `best_bid` from the last element. The empty-side fixture yields `None` plus `INCOMPLETE`. A crossed fixture yields `ladder_refusal` of `CROSSED_BOOK`.
- Read: `agent-docs/modeling/schema-patterns.md`, `agent-docs/qa/methodology/test-design-techniques.md`.

**T6 · `market.py`: `Outcome`, `MarketVersion`, `ClaimFields`, `claim_hash`** — owner `backend`, size M, after T2, T4.

- Files: `src/pme/contracts/market.py`, `tests/contracts/test_market.py`, `tests/contracts/fixtures/gamma_market_v2_token_ids.json`.
- Do: `MarketVersion` carries the observed state: `venue`, `venue_market_id`, `market_type`, `group_role`, `comparator`, `threshold_micros`, `deadline_ms`, `time_basis`, `tick_micros`, `settlement_authority`, `settlement_authority_proxied`.
- Do: it also carries `rules_primary`, `rules_secondary`, `series_id`, `market_status`, `outcome_indices`. `time_basis` is `instant` or `close_of_period`.

- Do: `ClaimFields` is the hash subset — subject, comparator, `threshold_micros`, deadline plus time basis, `tick_micros`, the outcome set, normalised rules text — and holds no field for any excluded name (anchor line 782).
- Do: `claim_hash(fields)` returns `"v1:" + sha256` over canonical JSON (sorted keys, ints only, `""` to `None`); `CLAIM_HASH_VERSION = "v1"`.
- Do: `parse_token_ids(payload, *, version)` reads the v1 `clobTokenIds` string and the v2 `positionIds` array, index 0 = YES.

- Check: `uv run pytest tests/contracts/test_market.py -q`. Mutating any excluded fact leaves `claim_hash` unchanged, diffed against a mutated twin. An empty string and an absent field hash the same. A v1 and a v2 fixture yield the same token pair.
- Check: a fixed fixture hashes to a literal digest, so a canonicalisation change fails instead of silently re-hashing.
- Read: `agent-docs/modeling/schema-patterns.md`, `agent-docs/migrations/schema-evolution-and-migrations.md`.

**T7 · `records.py`: `Trade`, `Resolution`, `FeeSpec`** — owner `backend`, size M, after T2, T3.

- Files: `src/pme/contracts/records.py`, `tests/contracts/test_records.py`, `tests/contracts/fixtures/gamma_resolution_69_sentinel.json`.
- Do: `Trade(venue, market_id, outcome_index, price_micros, qty_micros, qty_basis, taker_side, ts_exchange_ms, ts_recv_ms, venue_trade_id)`.
- Do: `Resolution(venue, market_id, observed_at_ms, status, payouts_micro_usdc, settlement_value_micros, settlement_ts_ms, symmetric_payout, resolution_source, proposed_price)` where `proposed_price == 69` decodes to `None` and `symmetric_payout` is a stored fact (anchor line 316).
- Do: `FeeSpec(venue, spec_hash, fee_type, fee_multiplier, rate, exponent, effective_from_ms, effective_to_ms, market_class)` keeps `fee_multiplier` an `int` in micros and has no float field. `exponent != 1` is stored, and P20 later reads it as `UNKNOWN_FEE_SCHEME`.

- Check: `uv run pytest tests/contracts/test_records.py -q`. `proposed_price: 69` gives `None`. `[1_000_000, 0]` and `[500_000, 500_000]` both validate and set `symmetric_payout` to `False` then `True`. A wrong-length `payouts` array refuses.
- Read: `agent-docs/modeling/data-types-and-integrity.md`.

**T8 · `match.py`: `GateResult` and `MatchEvidence`** — owner `backend`, size S, after T2.

- Files: `src/pme/contracts/match.py`, `tests/contracts/test_match.py`.
- Do: `GateOutcome` (PASS, FAIL, UNKNOWN), `GateResult(gate, outcome, detail)`, `GateId` (H1…H5), `MatchEvidence(a_version, b_version, scorer_version, gates, soft_components, tier, claim_hash_a, claim_hash_b)`.
- Do: a validator requires H1…H5 all present, and `tier == AUTO` implies every gate is `PASS` (anchor line 283, D-05). Soft scores stay per-rule components, never one opaque number.
- Check: `uv run pytest tests/contracts/test_match.py -q`. A missing gate refuses. `tier=AUTO` with one `UNKNOWN` gate refuses. `tier=REVIEW` with a `FAIL` is allowed and keeps every gate readable.
- Read: `agent-docs/modeling/schema-patterns.md`.

**T9 · `ladder.py`: `Clip`, `Rung`, `EdgeLadder`, `PaperFill`, `ladder_refusal`** — owner `backend`, size M, after T3, T4, T6.

- Files: `src/pme/contracts/ladder.py`, `tests/contracts/test_ladder.py`.
- Do: `Clip(qty_micros, qty_basis)`, `Rung(value, unit, qty_basis, status, reason)`, `PaperFill(run_id, ladder_id, leg, qty_micros, qty_basis, price_micros, fee_micros, reject_reason, ts_ms)`.
- Do: `EdgeLadder(pair_id, direction, clip_micros, clip_basis, realization, fee_spec_version, haircut_spec_version, fill_risk_micros, market_version_a, market_version_b, snapshot_a, snapshot_b, rungs, computed_at_ms)`.

- Do: validators — `reason` strips and rejects `""`; `(value is None) == (status is RungStatus.NOT_COMPUTED)`; `reason is not None` iff `NOT_COMPUTED`.
- Do: validators — `rungs[0].unit == "bps"` and `rungs[1:].unit == "micros"`; every rung basis equals `clip_basis`; `fill_risk_micros > 0` (anchor line 535).
- Do: `ladder_refusal(ladder) -> Refusal | None` returns the first row-level guard failure.

- Check: `uv run pytest tests/contracts/test_ladder.py -q`. Worked example A constructs with `L3 == -980_900`. A rung with a value and `NOT_COMPUTED` raises. A `NOT_COMPUTED` rung with no reason raises. A 4-tuple refuses by type. `bps` on rung 1 raises. A mixed basis raises. `fill_risk_micros=0` raises.
- Check: property over generated ladders — `ladder_refusal` not `None` implies every rung is `NOT_COMPUTED`.
- Read: `agent-docs/modeling/data-types-and-integrity.md`, `agent-docs/qa/methodology/assertions-oracles-and-snapshots.md`.

**T10 · Public surface, the float ban, the import-graph proof** — owner `backend`, size S, after T5–T9.

- Files: `src/pme/contracts/__init__.py`, `tests/contracts/test_public_surface.py`, `tests/architecture/test_no_float_in_money_paths.py`.
- Do: `__init__.py` re-exports every public symbol with an explicit `__all__`.
- Do: the float ban is an AST scan over `src/pme/contracts/**` and `src/pme/pricing/**`: no `ast.Constant` float, no `float` annotation, no `float()` call, no `Fraction` outside `pme.pricing.fees`.
- Do: prove it with a planted violating module in `tmp_path`, the pattern `tests/architecture/test_import_contract.py` already uses, so the test fails when the scan is broken the other way.

- Do: walk `model_fields` over every contract model and assert no field annotation is `float`; that covers inherited fields and costs less than reading source.
- Check: `uv run pytest tests/architecture/test_no_float_in_money_paths.py tests/contracts/test_public_surface.py -q`, plus `uv run mypy src` and `uv run lint-imports` green.
- Check: `test_public_surface` asserts every `__all__` name imports and that `pme.contracts` has no `pme.` import outside itself.
- Read: `agent-docs/architect/design/domain-boundaries-and-modularity.md`, `agent-docs/qa/automation/assertions-oracles-and-snapshots.md`.

**T11 · ADRs 0001–0004** — author `architect`, review `backend`, size S, parallel with T2–T4.

- Files: `docs/adr/0001-import-layers.md`, `docs/adr/0002-integer-micros-and-qty-basis.md`, `docs/adr/0003-depth-in-object-store.md`, `docs/adr/0004-capture-first.md`.
- Do: each ADR carries context, decision, consequences, the evidence line it cites and the errata it files.
- Do: 0001 covers layer order, the flat-package rule, and `pme.normalize` absent from `.importlinter` as the P10 revisit trigger.
- Do: 0002 covers micros, basis on every quantity, strict ints, `Decimal` at the boundary, the lax-`int` `"10.00"` trap, and the three float-typed spec fields with where each converts.

- Do: 0003 covers depth in S3, `book_head` plus `book_snapshot_index` in Postgres, and retention as a budget (anchor 132). 0004 covers capture from P12 and unrecoverable history (anchor 144).
- Check: every file has an H1, a `**Status:**` line and an `**Evidence:**` line; the anchor's seven titles appear verbatim across T11 and T12.
- Read: `agent-docs/architect/design/domain-boundaries-and-modularity.md`, `agent-docs/documentation/adrs-traceability-and-communication.md`.

**T12 · ADRs 0005–0007** — author `architect`, review `backend`, size S, parallel with T7–T9.

- Files: `docs/adr/0005-fees-as-versioned-data.md`, `docs/adr/0006-redis-repairs-bronze-is-record.md`, `docs/adr/0007-auto-tier-is-a-conjunction.md`.
- Do: 0005 covers fees on Series and Event with overrides and never on Market, the Kalshi `ceil` and rebate-alignment step, and `fill_risk_micros` as a per-contract constant.
- Do: 0005 also covers the Polymarket rate 0.01/0.05 with 5 dp and a minimum, and `exponent != 1` refusing rather than pricing.
- Do: 0006 covers `XTRIM … ACKED`, the keyframe cadence and bronze as the record. 0007 covers the H1–H5 conjunction, `tier=AUTO` implying every gate `PASS`, and `DEADLINE_INFERRED` forcing `REVIEW`.

- Check: the same form check as T11; `docs/adr/0008-*` is absent, because P19 owns it.
- Read: `agent-docs/documentation/adrs-traceability-and-communication.md`, `agent-docs/resilience-security/fault-isolation-and-consistency.md`.

**T13 · Close-out: README, provenance completeness, full gate** — owner `devops`, size S, after T1–T12.

- Files: `README.md`, `tests/contracts/fixtures/_provenance.yaml`.
- Do: fix `README.md:70` to `notional_micros`.
- Do: record under "Deviations from the design plan" the hypothesis dependency, `claim_hash` in `pme.contracts` rather than `pme.store`, the `QtyBasis` duplication with its parity test, and doc-derived Kalshi fixtures pending P6.
- Do: complete `_provenance.yaml` for every file in `tests/contracts/fixtures/`, with `kind: recorded | doc-derived` and, for doc-derived, the anchor fact line encoded.

- Check: `uv run ruff format --check . && uv run ruff check . && uv run mypy src && uv run lint-imports && uv run pytest -q` all exit 0, from a fresh clone in under 10 minutes.

## Dependencies

```text
T1 ──┬─────────────────────────────────────┬── T4 ──┬── T5 ──┐
     │                                     │        ├── T6 ──┤
T2 ──┼── T3 ───────────────────────────────┘        │        ├── T10 ── T13
     ├── T7 ────────────────────────────────────── ┤        │
     ├── T8 ───────────────────────────────────────┘        │
     └───────────────────────────────────────────── T9 (T3, T4, T6)
```

Wave order for a single agent: T1, T2, T11 → T3, T8, T12 → T4, T7 → T6 → T5 → T9 → T10 → T13.

No two concurrent tasks share a file. T2 owns `settings.py` and `.env.example`, T13 owns `README.md`, T11 and T12 own disjoint ADR files.

## Done

- `pme.contracts` holds all eleven models, fourteen enums and six validator families, importing nothing from `pme` outside itself.
- `hypothesis` is in the `test` group and locked. Property suites for quantity, scalars, book and ladder pass with bounded collections.

- Five quirk fixtures pass with provenance: bids-only/best-last, empty side omitted, JSON-string arrays, `69` sentinel, 34-digit price.
- Anchor acceptance line 565 is proven by named tests, per the mapping under Goal.
- ADRs 0001–0007 exist with the anchor's fixed titles and cite their evidence lines.

- `uv run ruff format --check . && uv run ruff check . && uv run mypy src && uv run lint-imports && uv run pytest -q` is green.

## Remaining

- Raw venue payload models and complement derivation: P6 (Kalshi), P7 (Polymarket). They replace the doc-derived fixtures.
- The raw→canonical adapters, dead-letter and `contract_probe`: P10. That phase also teaches `.importlinter` about `pme.normalize`.
- `BookDelta.apply`, the staleness machine and the keyframe comparison: P14.

- The depth walk, the five rungs' arithmetic and `PRICE_BELOW_TICK` at the ladder: P25.
- Incrementing `contract_validation_failures_total` at the parse boundary: P6, P7, P10.
- `docs/adr/0008` and the gold layer: P19.

- `py.typed`: not required by the anchor. `src` imports keep `# type: ignore[import-untyped]` until a later phase adds it.

## Blockers

None. Three items need the anchor owner, and none stops execution.

- `qty_basis` says `notional` in shipped Phase 2 code and `notional_micros` at anchor lines 126 and 237. T2 and T13 edit `src/pme/platform/settings.py:18`, `.env.example:28` and `README.md:70` to match the anchor.
- If the author meant `notional`, the anchor is what moves. Either way this does not gate T1, T3 or T4.
- Anchor line 75 says `clobRewards` is a JSON string; the captured bytes carry an array. It is already recorded as OBS-1 in `tests/venues/polymarket/fixtures/_provenance.yaml`.

- Kalshi has no captured fixture anywhere in the repo. T5 and T7 ship doc-derived fixtures stamped `kind: doc-derived`; P6 replaces them with recorded 200 bodies.
