# Repack Atomic Todo

## Findings

- `chain_makers.go` does not decide atomic extdata contents itself.
- Block extdata is chosen by the consensus callback path:
  - `StateProcessor.processSerial`
  - `DummyEngine.Finalize` / `DummyEngine.FinalizeAndAssemble`
  - `atomic/vm.onExtraStateChange` / `atomic/vm.onFinalizeAndAssemble`
- For accepted blocks, atomic txs are extracted from `customtypes.BlockExtData(block)`, not from `block.Transactions()`.
- Missed state transitions are therefore not extra normal EVM txs, but atomic txs embedded in block extdata.

## Missed Atomic Effects

- Import txs:
  - add AVAX or multicoin balances through `UnsignedImportTx.EVMStateTransfer`
  - this is the likely cause of early `insufficient funds` failures
- Export txs:
  - subtract balances
  - update nonces for exporting accounts

## Current Experimental Direction

- Keep the live repack builder path for normal EVM txs.
- Treat source blocks primarily as a tx supply stream.
- For research mode:
  - keep atomic import effects
  - drop atomic export txs
  - consider nonce rewriting separately if needed

## Open Work

- Decide how to represent kept atomic imports in emitted repacked blocks.
  - simplest execution-only path: apply import state effects directly before normal tx execution
  - more faithful path: marshal kept imports into block extdata during emitted block assembly
- Handle pre-AP5 vs AP5+ atomic extdata encoding.
  - pre-AP5: singular atomic tx encoding
  - AP5+: batch atomic tx encoding
- Verify whether a later-state snapshot such as block `67000000` avoids the early-state import dependency issue seen from fresh genesis.

## Test Result With Copied State At Block 67000000

- Using `/users/squ27/avax/blocks/exec-data` as the current-state snapshot, the earlier `insufficient funds for gas * price + value` failure does not persist.
- The repack run starts from block `67000001` as expected and reaches the first emitted repacked block.
- The current blocker is later in block emission, during state commit for the new block:
  - `commit state for block 67000001: no block hash provided for block 67000001`
- This points to emitted-block state commit plumbing rather than missing source-chain balances.
- The canonical chain path in `core/blockchain.go` passes block-hash payload through `stateconf.WithTrieDBUpdateOpts(...)` when committing state; the repack builder currently does not.
