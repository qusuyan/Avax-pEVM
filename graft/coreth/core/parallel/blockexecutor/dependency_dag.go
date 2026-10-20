// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package blockexecutor

import (
	"fmt"
	"math"
	"sort"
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
// The graph is produced by BuildDependencyDAG from recorded access sets: the
// repack block builder (tests/repack/dag.go) records them while speculatively
// executing each transaction and stores the graph next to the block
// (tests/reexecute/dag.go); the informed executor consumes it, handing out
// tx b only once every tx in Preds[b] has finished executing.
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

// TxAccessSets is one transaction's recorded state accesses, each keyed by
// an opaque string that identifies a state object (the producer decides the
// encoding; identical keys mean the same object). Writes holds absolute
// writes (sets, nonce, code, storage, lifecycle); DeltaWrites holds
// commutative balance deltas, which fold on top of the last absolute value.
type TxAccessSets struct {
	Reads       map[string]struct{}
	Writes      map[string]struct{}
	DeltaWrites map[string]struct{}
}

// BuildDependencyDAG derives the dependency graph of a block from its
// transactions' access sets, in block order (node b is txs[b]).
//
// For each key in txs[b].Reads, b gets an edge from the last transaction
// before it whose Writes holds the key and from every transaction after that
// one whose DeltaWrites holds it (or all delta writers, with no absolute
// write before b). Earlier absolute writers get no edge: the MVCC block
// state resolves b's read to the highest index below b, so only the last
// absolute writer and the deltas after it are read. Write-after-read and
// write-after-write pairs get no edge either, and a transaction never
// depends on itself. A key in both Writes and DeltaWrites of one
// transaction counts as an absolute write.
//
// Precondition: every writer a reader depends on precedes it in txs. A
// writer at a higher index than a reader of the same key is
// indistinguishable from a legitimate write-after-read, so it cannot be
// detected here; that edge would silently be missing.
func BuildDependencyDAG(txs []TxAccessSets) (*DependencyDAG, error) {
	if uint64(len(txs)) > math.MaxUint32 {
		return nil, fmt.Errorf("block has %d transactions, exceeds uint32 index space", len(txs))
	}
	preds := make([][]uint32, len(txs))
	// writers[k] lists, in increasing order, the transactions a reader of k
	// depends on: the last absolute writer of k so far, if any, followed by
	// the delta writers after it. An absolute write resets the list.
	writers := make(map[string][]uint32)
	// marked[a] == b+1 iff a is already a predecessor of the b being
	// processed, so a writer of several keys b reads is added once.
	marked := make([]uint32, len(txs))
	for i := range txs {
		b := uint32(i)
		tx := &txs[i]
		var bPreds []uint32
		for k := range tx.Reads {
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
		for k := range tx.Writes {
			writers[k] = []uint32{b}
		}
		for k := range tx.DeltaWrites {
			if _, absolute := tx.Writes[k]; absolute {
				continue // b already listed as the last absolute writer
			}
			writers[k] = append(writers[k], b)
		}
	}
	dag := &DependencyDAG{Preds: preds}
	if err := dag.Validate(); err != nil {
		return nil, fmt.Errorf("built dependency DAG is malformed: %w", err)
	}
	return dag, nil
}
