// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package blockexecutor

import (
	"fmt"
	"math"
)

// DependencyDAG is the read-after-write dependency graph of one block's
// transactions. Nodes are transaction indices in block order; there is an
// edge a -> b iff a < b and b reads a state key whose value, under the
// txIndex-keyed MVCC block state, a contributes to: a is the last absolute
// writer of the key before b, or a commutative balance delta writer after
// that last absolute write (deltas fold, so a reader needs all of them).
// Earlier absolute writers, write-after-read and write-after-write pairs
// carry no edge: a transaction only ever reads the highest-index version
// below its own, so none of them constrains execution order.
//
// The graph is produced by the repack block builder (tests/repack/dag.go)
// from the read/write sets it records while speculatively executing each
// transaction, stored next to the block (tests/reexecute/dag.go) and consumed
// by the informed executor, which only hands out tx b once every tx in
// Preds[b] has finished executing.
//
// The graph can still contain transitive edges (b depends on a directly and
// through another predecessor); they do not change the longest path or the
// set of valid schedules.
type DependencyDAG struct {
	// Preds[b] lists every a < b with an edge a -> b, strictly increasing and
	// without duplicates. An entry may be nil or empty for a transaction with
	// no dependencies.
	Preds [][]uint32
}

// TxCount returns the number of transactions (nodes) in the graph.
func (d *DependencyDAG) TxCount() int {
	if d == nil {
		return 0
	}
	return len(d.Preds)
}

// Validate checks the structural invariants every DependencyDAG must hold
// regardless of the block it describes: each Preds[b] is strictly increasing
// and every entry is < b. Decoders call it on untrusted bytes; the executor
// calls ValidateForBlock, which also pins the node count to the block.
func (d *DependencyDAG) Validate() error {
	if d == nil {
		return fmt.Errorf("nil dependency DAG")
	}
	if uint64(len(d.Preds)) > math.MaxUint32 {
		return fmt.Errorf("dependency DAG has %d transactions, exceeds uint32 index space", len(d.Preds))
	}
	for b, preds := range d.Preds {
		for i, a := range preds {
			if uint64(a) >= uint64(b) {
				return fmt.Errorf("tx %d: predecessor %d is not a lower index", b, a)
			}
			if i > 0 && preds[i-1] >= a {
				return fmt.Errorf("tx %d: predecessors not strictly increasing at position %d (%d then %d)", b, i, preds[i-1], a)
			}
		}
	}
	return nil
}

// ValidateForBlock is Validate plus the check that the graph has exactly one
// node per transaction of the block it is applied to.
func (d *DependencyDAG) ValidateForBlock(txCount int) error {
	if err := d.Validate(); err != nil {
		return err
	}
	if len(d.Preds) != txCount {
		return fmt.Errorf("dependency DAG has %d transactions, block has %d", len(d.Preds), txCount)
	}
	return nil
}

// EdgeCount returns the total number of edges.
func (d *DependencyDAG) EdgeCount() int {
	if d == nil {
		return 0
	}
	n := 0
	for _, preds := range d.Preds {
		n += len(preds)
	}
	return n
}

// MaxInDegree returns the largest number of predecessors any transaction has.
func (d *DependencyDAG) MaxInDegree() int {
	if d == nil {
		return 0
	}
	n := 0
	for _, preds := range d.Preds {
		n = max(n, len(preds))
	}
	return n
}

// LongestPath returns the number of transactions on the longest dependency
// chain: 1 for a non-empty graph with no edges, 0 for an empty graph. It is
// the critical path an executor with perfect knowledge of the graph cannot
// shorten, and the counterpart of PackedBlock.LongestChain in tests/repack.
// Requires a graph that passes Validate.
func (d *DependencyDAG) LongestPath() int {
	if d == nil || len(d.Preds) == 0 {
		return 0
	}
	depth := make([]int, len(d.Preds))
	longest := 0
	for b, preds := range d.Preds {
		best := 0
		for _, a := range preds {
			best = max(best, depth[a])
		}
		depth[b] = best + 1
		longest = max(longest, depth[b])
	}
	return longest
}
