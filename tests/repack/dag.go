package repack

import (
	"fmt"
	"math"
	"sort"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
)

// BuildDependencyDAG derives the read-after-write dependency graph of an
// emitted block from the access sets recorded for its transactions
// (Candidate.Metadata, captured by Executor.ObserveCandidate). txs must be in
// final block order: node b is txs[b].
//
// For each key in txs[b].Metadata.ReadSet, b gets an edge from the last
// transaction before it whose WriteSet holds the key (an absolute write) and
// from every transaction after that one whose CommWriteSet holds it (a
// commutative balance delta: deltas fold on top of the last absolute value,
// so a reader depends on all of them, even though two deltas commute with
// each other). Earlier absolute writers get no edge: the MVCC block state
// resolves b's read to the highest index below b, so only the last absolute
// writer and the deltas after it are read (see blockexecutor.DependencyDAG).
// Write-after-read and write-after-write pairs get no edge either.
//
// This is the same last-writer rule the policies use for
// PackedBlock.LongestChain, so the DAG's longest path equals it for a policy
// that follows both write sets (cross-worker); sequential_fill and very_bad
// ignore delta writers in their chain, which the DAG does not.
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
// conflict_aware: the busiest conflicting queue). A policy
// that placed a reader before one of its writers would hand out a block that
// fails re-execution on its reused receipts, and here it would silently lose
// that edge: the forward pass only knows writers at lower indices, and a
// writer at a higher index is indistinguishable from a legitimate
// write-after-read, so nothing here can detect the violation from the access
// sets alone (the read versions would be needed; accessSetFromReadSet
// discards them).
func BuildDependencyDAG(txs []PackedTx) (*blockexecutor.DependencyDAG, error) {
	if uint64(len(txs)) > math.MaxUint32 {
		return nil, fmt.Errorf("block has %d transactions, exceeds uint32 index space", len(txs))
	}
	preds := make([][]uint32, len(txs))
	// writers[k] lists, in increasing order, the transactions a reader of k
	// depends on: the last absolute writer of k so far, if any, followed by
	// the delta writers after it. An absolute write resets the list.
	writers := make(map[string][]uint32)
	// marked[a] == b+1 iff a is already a predecessor of the b being processed,
	// so a writer of several keys b reads is added once.
	marked := make([]uint32, len(txs))
	for i := range txs {
		b := uint32(i)
		meta := &txs[i].Candidate.Metadata
		var bPreds []uint32
		for k := range meta.ReadSet {
			for _, a := range writers[k] {
				if marked[a] == b+1 {
					continue
				}
				marked[a] = b + 1
				bPreds = append(bPreds, a)
			}
		}
		if len(bPreds) > 0 {
			sort.Slice(bPreds, func(x, y int) bool { return bPreds[x] < bPreds[y] })
			preds[i] = bPreds
		}
		for k := range meta.WriteSet {
			writers[k] = []uint32{b}
		}
		for k := range meta.CommWriteSet {
			if _, absolute := meta.WriteSet[k]; absolute {
				continue // b already listed as the last absolute writer
			}
			writers[k] = append(writers[k], b)
		}
	}
	dag := &blockexecutor.DependencyDAG{Preds: preds}
	if err := dag.Validate(); err != nil {
		return nil, fmt.Errorf("built dependency DAG is malformed: %w", err)
	}
	return dag, nil
}
