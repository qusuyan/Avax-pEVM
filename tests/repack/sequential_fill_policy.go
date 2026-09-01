package repack

import (
	"fmt"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/log"
)

// SequentialFillPolicy preserves transaction order and fills blocks
// sequentially. Admission is based on tx gas limit, while consumed capacity is
// based on gas used.
type SequentialFillPolicy struct {
	constraints Constraints
	current     PackedBlock
	usedGas     uint64
	// lastWriterDepth tracks, per key, the RAW dependency depth of its latest
	// writer in the current block, so the block's longest RAW chain
	// (current.LongestChain) is a by-product of placement. Reset per block.
	// lastWriterGas / lastWriterTime mirror it for the gas- and time-weighted
	// critical paths (summed scheduler gas / execution nanos of the latest writer).
	lastWriterDepth map[string]int
	lastWriterGas   map[string]uint64
	lastWriterTime  map[string]int64
}

func (SequentialFillPolicy) Name() string { return "sequential_fill" }

func NewSequentialFillPolicy(constraints Constraints) (*SequentialFillPolicy, error) {
	constraints, err := NormalizeConstraints(constraints)
	if err != nil {
		return nil, err
	}
	return &SequentialFillPolicy{
		constraints: constraints,
		current: PackedBlock{
			GasLimit: constraints.GasLimit * constraints.Workers,
		},
	}, nil
}

// PushCandidate attempts to place the candidate in the current block. If the
// current block cannot accommodate the candidate, the current block is flushed
// and the builder is expected to retry the deferred candidate from pending.
func (p *SequentialFillPolicy) PushCandidate(cand Candidate) (PushResult, error) {
	if cand.Tx == nil {
		return PushResult{}, fmt.Errorf("nil tx at sequence %d", cand.Sequence)
	}
	var result PushResult
	gasLimit := cand.Tx.Gas()
	gasUsed := cand.Metadata.EffectiveGas(gasLimit)
	if len(p.current.Txs) == 0 && p.current.GasLimit < gasLimit {
		log.Info("Including large singleton txn", "Gas", gasLimit)
		p.current.GasLimit = gasLimit
	}
	remainingGas := p.current.GasLimit - p.usedGas
	if gasLimit > remainingGas {
		result.EmittedBlock = p.flush()
		return result, nil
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
	// Txs are placed in source order, so the latest writer of a key seen so far
	// is the predecessor — no sort needed. The gas/time chains follow the same
	// edges but sum scheduler gas / execution nanos instead of counting hops, so
	// each picks its own predecessor (max) independently.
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
	for k := range cand.Metadata.WriteSet {
		if p.lastWriterDepth == nil {
			p.lastWriterDepth = make(map[string]int)
			p.lastWriterGas = make(map[string]uint64)
			p.lastWriterTime = make(map[string]int64)
		}
		p.lastWriterDepth[k] = depth
		p.lastWriterGas[k] = gasDepth
		p.lastWriterTime[k] = timeDepth
	}
	result.CandidateIncluded = true
	return result, nil
}

func (p *SequentialFillPolicy) ForceEmitCurrent() (*PackedBlock, *blockexecutor.Schedule, error) {
	return p.flush(), nil, nil
}

func (p *SequentialFillPolicy) flush() *PackedBlock {
	if len(p.current.Txs) == 0 {
		return nil
	}
	block := p.current
	p.current = PackedBlock{GasLimit: p.GasLimit()}
	p.usedGas = 0
	p.lastWriterDepth = nil
	p.lastWriterGas = nil
	p.lastWriterTime = nil
	return &block
}

func (p *SequentialFillPolicy) GasLimit() uint64 {
	return p.constraints.GasLimit * p.constraints.Workers
}

func (p *SequentialFillPolicy) NumWorkers() uint64 {
	return 1
}
