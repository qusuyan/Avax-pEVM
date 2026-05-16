# Repack Top-Level Gas Ordering TODO

## Status

TODO. The current repack policy still orders emitted `PackedBlock.Txs` by speculative transaction gas used.

## Context

The deterministic scheduler now makes placement/progress decisions using top-level gas rather than raw transaction gas consumption. Repacked block ordering should use the same notion so that the offline packed order matches scheduler-visible progress.

## Required Change

- Extend candidate metadata with the scheduler/top-level gas value used for ordering.
- Populate that value during speculative execution.
- Update policy placement intervals to use top-level gas where appropriate.
- Update `PackedBlock.SortByStartGas` or its inputs so emitted block order is derived from top-level start gas.
- Keep transaction gas-limit admission separate from top-level-gas ordering.

## Tests

- Add policy tests where transaction gas used and top-level gas differ, proving emitted order follows top-level gas.
- Add a repack builder test that validates concrete emitted block order follows the policy's top-level-gas order.
- Add a microbench setup smoke test covering the top-level-gas ordering path once the metadata is available.
