# Contracts

Typed vocabulary shared by every other package: frozen pydantic models, enums, scalar parsers and venue coercion helpers. Nothing here does I/O or reads settings.

## Core vocabulary

- `enums.py`: `ReasonCode`, `MarketStatus`, `BookStatus`, `BookSource`, `Tier`, `QtyBasis`, `Unit`, `RungStatus` and related enums.
- `quantity.py`: `StrictInt`, `Micros`, `PriceMicros`, `FrozenModel`, `Quantified`, `Refusal`, `assert_same_basis`.
- `scalars.py`: `Decimal` parsing (`parse_fixed`, `parse_price_micros`, `parse_count_micros`, `parse_venue_float`, `is_on_tick`), `read_decimal`, `shown`, bound constants.
- `parsing.py`: pure helpers shared by venue parse modules (`shown`, `object_payload`, `required_text`, `optional_text`, `price_micros`, `refuse`, `checked`, `ParseRefused`); each returns `Refusal` on bad input.
- `clauses.py`: `CLAUSE_HASH_VERSION`, `clause_normalizer`, `clause_hash`; the versioned join key for claim amendments.
- `normalize.py`: `DeadLetterReason`; the closed dead-letter reason enum the store schema renders into a CHECK.

## Domain models

- `book.py`: `BookLevel`, `BookView`, `BookDelta`, `assemble_view`, `age_and_status`, `best`, `is_crossed`, `normalize_best_first`.
- `ladder.py`: `Clip`, `Rung`, `EdgeLadder`, `PaperFill`, `ladder_refusal`.
- `records.py`: `Trade`, `Resolution`, `FeeSpec` (Decimal rates, rejects float).
- `match.py`: `GateId`, `GateOutcome`, `GateResult`, `MatchEvidence`, `REQUIRED_GATES`.
- `market.py`: `MarketVersion`, `TickRange`, `ClaimFields`, `claim_hash`, `parse_token_ids`.

## Surface and rules

- `__init__.py` re-exports the public surface; `tests/contracts/test_public_surface.py` pins that every name resolves.
- Imports only stdlib and pydantic, plus relative imports inside the package.
- No float or Fraction on these money paths; an architecture test scans the package.
- A rung is a number or `NOT_COMPUTED` with a reason; an unknown cost is never zero.
