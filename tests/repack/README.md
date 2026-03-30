# Repack Tooling

This package provides an isolated offline repacking path for part 2.

It currently includes:

- a common candidate and metadata model
- a `sequential_fill` packing policy baseline
- a `conflict_aware` packing policy implementing the queue-based greedy design
- an offline `pack` command for fair policy comparison over the same input block range
- helpers to build valid synthetic blocks from packed transaction groups
- helpers to serialize packed blocks into the same height-keyed LevelDB format used by `tests/reexecute`

The intent is to keep repacking logic independent from the production miner path.

## Current Slice

The current implementation is designed for synthetic and offline workflows first:

- compare `sequential_fill` vs `conflict_aware` on the same transaction stream
- derive speculative gas/read/write metadata by executing transactions against a snapshot-backed chain state
- materialize packed plans into block sequences using `core.GenerateChain`
- hand off any replay of serialized block sequences to the existing `tests/reexecute` tooling

The next iteration can refine the speculative execution path and real historical block workflows without changing the policy interfaces.
