package repack

import (
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
)

// BuildDependencyDAG derives the read-after-write dependency graph of an
// emitted block from the access sets recorded for its transactions
// (Candidate.Metadata, captured by Executor.ObserveCandidate). txs must be in
// final block order: node b is txs[b]. The rule is
// blockexecutor.BuildDependencyDAG's, with ReadSet as the reads, WriteSet as
// the absolute writes and CommWriteSet as the delta writes; it is the same
// last-writer rule the policies use for PackedBlock.LongestChain, so the
// DAG's longest path equals it for a policy that follows both write sets
// (cross-worker); sequential_fill and very_bad ignore delta writers in their
// chain, which the DAG does not.
//
// Precondition: every writer a reader depends on precedes it in txs. The
// access sets were recorded against the builder's block state in commit
// order (a re-offered candidate is re-observed, so its reads only come from
// already-committed writers), and the final order is the policy's:
// sequential_fill and very_bad emit in inclusion order (Txs is appended per
// included push and never sorted, so final order is commit order);
// cross_worker and conflict_aware sort by validation position
// (SortByValidatePosition) and place a reader's validation after every prior
// writer's (cross_worker: execFloor from priorWriteV / priorCommWriteV;
// conflict_aware: the busiest conflicting queue). A policy that placed a
// reader before one of its writers would hand out a block that fails
// re-execution on its reused receipts, and here it would silently lose that
// edge (see blockexecutor.BuildDependencyDAG).
func BuildDependencyDAG(txs []PackedTx) (*blockexecutor.DependencyDAG, error) {
	access := make([]blockexecutor.TxAccessSets, len(txs))
	for i := range txs {
		meta := &txs[i].Candidate.Metadata
		access[i] = blockexecutor.TxAccessSets{
			Reads:       meta.ReadSet,
			Writes:      meta.WriteSet,
			DeltaWrites: meta.CommWriteSet,
		}
	}
	return blockexecutor.BuildDependencyDAG(access)
}
