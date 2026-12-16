# Identity

Phase 9 identity resolution. Turns one venue's teed discovery frames into canonical records for `venue_series`, `venue_event`, `market` and `outcome`. Pure: no database, network or file reads.

## Files

- `groups.py`: `GroupRule` and `derive_group`, the one group rule both venues share. One event member gives `WHOLE` with cardinality 1 and `independent`; more give `MEMBER` with the event's market count and `one_yes` or `independent`.
- `kalshi.py`: Kalshi series, event and market records from REST payloads. A combo (`mve_collection_ticker`) or a non-binary `market_type` becomes a typed unresolved row; outcomes carry fixed YES/NO labels with null token ids.
- `polymarket.py`: Polymarket event, event membership and market records from Gamma payloads. Decodes the `outcomes` list, selects token ids by `version`, and carries `conditionId` onto both outcome rows.
- `resolver.py`: `resolve(venue, frames)` and the structural `Frame` protocol (`market_id`, `payload`). Decodes the `/markets`, `/events` and `/series` frames, joins each market to its event, applies the group rule and returns an `IdentityBatch`.

## Records

`pme.contracts.identity` holds the frozen records the resolver returns and the store writer consumes: `IdentityBatch` (`venue`, `series`, `events`, `markets`, `unresolved`), `MarketIdentity`, `IdentityOutcome`, `VenueEventIdentity`, `VenueSeriesIdentity`, `UnresolvedIdentity`, `IdentityReason` and `market_id_for`. `market_id` is `f"{venue}:{venue_market_id}"`. A `WHOLE` market has cardinality 1 and a `MEMBER` market at least 2, enforced by a model validator and a database check constraint.

## Purity

The package does no I/O. A frame that does not decode, or a market whose lifecycle is unreadable, logs a warning and contributes nothing to the batch. A market that cannot resolve returns an `UnresolvedIdentity` in `IdentityBatch.unresolved` with its `IdentityReason`; Phase 9 does not persist those reasons.

## Relations

- Fed by ingest: each poller's `run_cycle` tees its discovery frames through `RecordingWriter` and calls `resolve` once after a complete, non-resumed markets and events walk, then hands the batch to `store.market.write_identity`.
- Imports `pme.contracts` and `pme.venues.*` only. The layer order in `.importlinter` puts identity above venues and store, so the resolver names `Frame` structurally rather than importing `pme.bronze.segment` from its sibling layer.
- `store.market.write_identity` upserts `venue_series`, `venue_event`, `market` and `outcome` in one transaction and skips a market whose token id another market owns. `market_version` is written by `pme.normalize.runner`, not by identity.
- Identity tests belong in `tests/identity/`; the record types are covered by `tests/contracts/test_identity.py`.
