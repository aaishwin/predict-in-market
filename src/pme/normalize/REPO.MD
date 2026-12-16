# Normalize

Phase 10 silver normalization. Turns raw bronze discovery payloads from both venues into canonical market versions, with record-level validation and dead-letter reporting. The venue normalizers and validation are pure: no database, network or file reads. `runner.py` is the shell that owns the database and object-store I/O.

## Responsibilities

- One pure raw-to-canonical normalizer per venue that wraps the shipped `parse_market`; an absent field stays absent.
- Record-level validation that maps parser refusals to `DeadLetterReason` in `pme.contracts.normalize`, so a refused record yields no partial canonical row.
- Clause text extraction and hashing, delegating the hash to `pme.contracts.clauses`.
- `runner.py`: `python -m pme.normalize.runner run` reads every `raw_segment` row on channel `rest_markets` from the object store, normalizes in `ts_recv_ms` order, and writes the latest record per market with `write_market_version`; a refused record or page becomes a `dead_letter` row. `python -m pme.normalize.runner replay` re-runs one pending batch (`REPLAY_BATCH`) from the DLQ object copies and marks each success replayed with `replayed_at`. A refusal copies the payload to the object store under `DLQ_PREFIX` before the row insert, so a row never points at a missing object. `RetryPolicy` covers object-store and database failures only: a validation refusal is deterministic and never retried. It is a job, not a poller.
- A contract probe that walks recorded payload key paths against the pinned OpenAPI property paths and reports drift.

## Relations

- Imports `pme.contracts`, `pme.platform`, `pme.venues.*`, `pme.store` and `pme.bronze`; `.importlinter` places it between `pme.ingest` and `pme.identity | pme.book | pme.bronze`, so only layers above may import it and it imports no layer above.
- Bronze stays the system of record: normalization is re-runnable, and schedule wiring belongs to a later phase.
- `DLQ_PREFIX` (`Settings.dlq_prefix`, default `dlq`) is the object-store prefix the dead-letter copies live under; it sits beside the S3 prefix settings.
- Normalize tests belong in `tests/normalize/`; the record and reason types are covered by `tests/contracts/`.
