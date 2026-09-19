package repack

import (
	"fmt"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/log"
)

// veryBadWarmupFillPercent is the fraction of the block budget VeryBadPolicy fills
// with blindly-admitted (conflict-agnostic) transactions before it switches to
// preferring RAW-conflicting content. A small warm-up prefix seeds the block with
// several independent transactions instead of letting a single seed dictate the
// whole block's conflict structure.
const veryBadWarmupFillPercent = 5

// VeryBadPolicy is a deliberately bad but still rational single-lane packing
// policy. Like an incentive-driven builder it tries to consume as much block gas
// as possible; its badness is purely in content selection. It admits transactions
// blindly until the current block is veryBadWarmupFillPercent full, then prefers
// transactions that create a read-after-write (RAW) conflict with the current
// block, deferring RAW-clean candidates to pending. That lowers useful parallelism
// (long RAW chains, low IBP) while keeping the block full.
//
// The policy implements PendingBeforeEmitFiller: deferred RAW-clean candidates
// are re-offered through RetryPushCandidate at batch boundaries and admitted
// purely on a gas-fit basis, so spare capacity is filled rather than wasted.
//
// Placement, gas behavior, and the RAW critical-path metrics mirror
// SequentialFillPolicy exactly (one source-order lane on worker 0, nil schedule),
// so IBP and critical-path diagnostics stay comparable — they just show the low
// parallelism this policy is designed to produce.
type VeryBadPolicy struct {
	constraints Constraints
	// warmupGas is the gas-fill level below which PushCandidate admits candidates
	// blindly (regardless of conflict); at or above it the policy reverts to
	// admitting only RAW-conflicting candidates. Derived once from the block budget
	// (veryBadWarmupFillPercent of constraints.GasLimit).
	warmupGas uint64
	current   PackedBlock
	usedGas   uint64
	// blockWriteSet is the union of the write sets of every transaction already
	// placed in the current block. A candidate has a RAW conflict iff its read
	// set overlaps this union. Reset per block.
	blockWriteSet AccessSet
	// lastWriter* mirror SequentialFillPolicy: per key, the depth / summed gas /
	// summed exec-nanos of that key's latest writer in the current block, so the
	// block's longest RAW chain (and its gas- and time-weighted variants) is a
	// by-product of placement. Reset per block.
	lastWriterDepth map[string]int
	lastWriterGas   map[string]uint64
	lastWriterTime  map[string]int64
}

func (VeryBadPolicy) Name() string { return "very_bad" }

func NewVeryBadPolicy(constraints Constraints) (*VeryBadPolicy, error) {
	constraints, err := NormalizeConstraints(constraints)
	if err != nil {
		return nil, err
	}
	return &VeryBadPolicy{
		constraints: constraints,
		warmupGas:   constraints.GasLimit * veryBadWarmupFillPercent / 100,
		current: PackedBlock{
			GasLimit: constraints.GasLimit,
		},
	}, nil
}

// PushCandidate handles a fresh stream observation. While the current block is
// still in its warm-up window (filled below warmupGas), a candidate is admitted
// blindly regardless of conflict — including the first transaction of a block,
// since an empty block is always below warmupGas. Once the block fills past
// warmupGas, a candidate is admitted only if it has a RAW conflict with the
// current block; otherwise it is deferred to pending so the policy keeps preferring
// RAW-dependent content for the bulk of the block.
func (p *VeryBadPolicy) PushCandidate(cand Candidate) (PushResult, error) {
	if cand.Tx == nil {
		return PushResult{}, fmt.Errorf("nil tx at sequence %d", cand.Sequence)
	}
	if len(p.current.Txs) == 0 || p.usedGas < p.warmupGas || p.hasRawConflict(cand) {
		return p.include(cand)
	}
	// RAW-clean against a non-empty block past warm-up: defer for now. Pending
	// replay will re-offer it through RetryPushCandidate at a boundary.
	return PushResult{CandidateIncluded: false}, nil
}

// RetryPushCandidate handles a re-offer of an already-deferred (pending)
// candidate, and every offer of a filler transaction (see
// TxnBatchBuilder.fillFromSource). The first-pass RAW preference is dropped: the
// candidate is admitted on a pure gas-fit basis, so set-aside RAW-clean
// transactions fill spare capacity instead of being deferred forever.
func (p *VeryBadPolicy) RetryPushCandidate(cand Candidate) (PushResult, error) {
	if cand.Tx == nil {
		return PushResult{}, fmt.Errorf("nil tx at sequence %d", cand.Sequence)
	}
	return p.include(cand)
}

func (p *VeryBadPolicy) hasRawConflict(cand Candidate) bool {
	return Overlaps(cand.Metadata.ReadSet, p.blockWriteSet)
}

// include places the candidate using SequentialFillPolicy gas semantics: admit
// against tx.Gas(), consume EffectiveGas, widen an empty block's gas limit for an
// oversized singleton, and flush (emit) the current block when a candidate does
// not fit a non-empty block so it can be retried later.
func (p *VeryBadPolicy) include(cand Candidate) (PushResult, error) {
	gasLimit := cand.Tx.Gas()
	gasUsed := cand.Metadata.EffectiveGas(gasLimit)
	if len(p.current.Txs) == 0 && p.current.GasLimit < gasLimit {
		log.Info("Including large singleton txn", "Gas", gasLimit)
		p.current.GasLimit = gasLimit
	}
	remainingGas := p.current.GasLimit - p.usedGas
	if gasLimit > remainingGas {
		return PushResult{EmittedBlock: p.flush()}, nil
	}
	tx := PackedTx{
		Candidate: cand,
		Execute: Placement{
			WorkerID: 0,
			StartGas: p.usedGas,
			EndGas:   p.usedGas + gasUsed,
		},
	}
	p.current.Txs = append(p.current.Txs, tx)
	p.usedGas += gasUsed
	// RAW dependency depth: 1 + max depth of the latest writer of any key read.
	// Txs are placed in source order, so the latest writer of a key seen so far is
	// the predecessor — no sort needed. The gas/time chains follow the same edges
	// but sum scheduler gas / execution nanos, each picking its own predecessor.
	depth := 1
	var predGas uint64
	var predTime int64
	for k := range cand.Metadata.ReadSet {
		if d := p.lastWriterDepth[k]; d+1 > depth {
			depth = d + 1
		}
		if g := p.lastWriterGas[k]; g > predGas {
			predGas = g
		}
		if t := p.lastWriterTime[k]; t > predTime {
			predTime = t
		}
	}
	gasDepth := predGas + gasUsed
	timeDepth := predTime + cand.Metadata.ExecNanos
	if depth > p.current.LongestChain {
		p.current.LongestChain = depth
	}
	if gasDepth > p.current.LongestGasChain {
		p.current.LongestGasChain = gasDepth
	}
	if timeDepth > p.current.LongestTimeChain {
		p.current.LongestTimeChain = timeDepth
	}
	if p.lastWriterDepth == nil {
		p.lastWriterDepth = make(map[string]int)
		p.lastWriterGas = make(map[string]uint64)
		p.lastWriterTime = make(map[string]int64)
		p.blockWriteSet = make(AccessSet)
	}
	for k := range cand.Metadata.WriteSet {
		p.lastWriterDepth[k] = depth
		p.lastWriterGas[k] = gasDepth
		p.lastWriterTime[k] = timeDepth
		p.blockWriteSet[k] = struct{}{}
	}
	return PushResult{CandidateIncluded: true}, nil
}

func (p *VeryBadPolicy) ForceEmitCurrent() (*PackedBlock, *blockexecutor.Schedule, error) {
	return p.flush(), nil, nil
}

func (p *VeryBadPolicy) flush() *PackedBlock {
	if len(p.current.Txs) == 0 {
		return nil
	}
	block := p.current
	p.current = PackedBlock{GasLimit: p.constraints.GasLimit}
	p.usedGas = 0
	p.blockWriteSet = nil
	p.lastWriterDepth = nil
	p.lastWriterGas = nil
	p.lastWriterTime = nil
	return &block
}

func (p *VeryBadPolicy) GasLimit() uint64 {
	return p.constraints.GasLimit
}

func (p *VeryBadPolicy) NumWorkers() uint64 {
	return 1
}
