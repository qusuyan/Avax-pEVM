package repack

import (
	"fmt"

	"github.com/ava-labs/libevm/log"
)

// ConflictAwarePolicy implements the queue-based greedy repacking proposal from
// the design doc. It operates only on speculative metadata and remains
// isolated from the production miner path.
type ConflictAwarePolicy struct {
	constraints   Constraints
	current       PackedBlock
	queues        []queueState
	visibleBlocks uint
}

func (ConflictAwarePolicy) Name() string { return "conflict_aware" }

type queueState struct {
	workerID int
	gasUsed  uint64
	isFull   bool
	writeSet AccessSet
}

func (q *queueState) endGas() uint64 { return q.gasUsed }

func NewConflictAwarePolicy(constraints Constraints) (*ConflictAwarePolicy, error) {
	constraints, err := NormalizeConstraints(constraints)
	if err != nil {
		return nil, err
	}
	if constraints.Workers <= 0 {
		return nil, fmt.Errorf("workers must be positive")
	}
	p := &ConflictAwarePolicy{constraints: constraints}
	p.resetCurrent()
	return p, nil
}

func (p *ConflictAwarePolicy) PushCandidate(candidate Candidate) (PushResult, error) {
	if candidate.Tx == nil {
		return PushResult{}, fmt.Errorf("nil tx at sequence %d", candidate.Sequence)
	}
	gasLimit := candidate.Tx.Gas()
	gasUsed := candidate.Metadata.EffectiveGas(gasLimit)
	newGasLimit := p.constraints.GasLimit
	if newGasLimit < gasLimit {
		// for large single txns: since new gas limit is the same as txn gas limit,
		// it will only be accepted if we can place it in an empty queue, i.e. there
		// is no conflicting txns and there is an empty queue
		newGasLimit = gasLimit
	}
	queueIdx, ok := pickQueue(p.queues, candidate, gasLimit, newGasLimit)
	if !ok {
		if allQueuesFull(p.queues) {
			if len(p.current.Txs) == 0 {
				return PushResult{}, fmt.Errorf("all queues marked full with empty current block at sequence %d", candidate.Sequence)
			}
			block := p.current
			block.SortByStartGas()
			p.resetCurrent()
			return PushResult{Block: &block, CandidateIncluded: false}, nil
		}
		return PushResult{CandidateIncluded: false}, nil
	}
	// update gas limit if needed
	if newGasLimit > p.current.GasLimit {
		log.Info("Including large singleton txn", "Gas", gasLimit)
		p.current.GasLimit = newGasLimit
	}
	q := &p.queues[queueIdx]
	start := q.gasUsed
	packed := PackedTx{
		Candidate: candidate,
		Placement: Placement{
			WorkerID: q.workerID,
			StartGas: start,
			EndGas:   start + gasUsed,
		},
	}
	q.gasUsed += gasUsed
	q.writeSet.AddAll(candidate.Metadata.WriteSet)
	p.current.Txs = append(p.current.Txs, packed)
	p.current.QueueGasUsed[queueIdx] = q.gasUsed
	return PushResult{CandidateIncluded: true}, nil
}

func (p *ConflictAwarePolicy) EndSourceBlock() (*PackedBlock, error) {
	p.visibleBlocks++
	if p.visibleBlocks < p.constraints.LookaheadBlocks {
		return nil, nil
	}
	p.visibleBlocks = 0
	if len(p.current.Txs) == 0 {
		return nil, nil
	}
	block := p.current
	block.SortByStartGas()
	p.resetCurrent()
	return &block, nil
}

func (p *ConflictAwarePolicy) Finish() (*PackedBlock, error) {
	if len(p.current.Txs) == 0 {
		return nil, nil
	}
	block := p.current
	block.SortByStartGas()
	p.resetCurrent()
	return &block, nil
}

func (p *ConflictAwarePolicy) resetCurrent() {
	p.current = PackedBlock{
		GasLimit:     p.constraints.GasLimit,
		QueueGasUsed: make([]uint64, p.constraints.Workers),
	}
	p.queues = make([]queueState, p.constraints.Workers)
	for i := range p.queues {
		p.queues[i] = queueState{
			workerID: i,
			writeSet: make(AccessSet),
		}
	}
}

func pickQueue(queues []queueState, cand Candidate, gasLimit uint64, queueGasLimit uint64) (int, bool) {
	conflicting := make([]int, 0, len(queues))
	for i, q := range queues {
		if Overlaps(cand.Metadata.ReadSet, q.writeSet) {
			conflicting = append(conflicting, i)
		}
	}
	if len(conflicting) > 0 {
		best := conflicting[0]
		bestEndGas := queues[best].endGas()
		for _, idx := range conflicting[1:] {
			endGas := queues[idx].endGas()
			if endGas > bestEndGas || (endGas == bestEndGas && queues[idx].workerID < queues[best].workerID) {
				best = idx
				bestEndGas = endGas
			}
		}
		if gasLimit > queueGasLimit-queues[best].gasUsed {
			queues[best].isFull = true
			return 0, false
		}
		return best, true
	}

	best := -1
	for i := range queues {
		if gasLimit > queueGasLimit-queues[i].gasUsed {
			queues[i].isFull = true
			continue
		}
		if best == -1 || queues[i].gasUsed < queues[best].gasUsed || (queues[i].gasUsed == queues[best].gasUsed && queues[i].workerID < queues[best].workerID) {
			best = i
		}
	}
	if best == -1 {
		return 0, false
	}
	return best, true
}

func allQueuesFull(queues []queueState) bool {
	if len(queues) == 0 {
		return false
	}
	for _, q := range queues {
		if !q.isFull {
			return false
		}
	}
	return true
}

func (p *ConflictAwarePolicy) TotalGasLimit() uint64 {
	return p.constraints.GasLimit * p.constraints.Workers
}

func (p *ConflictAwarePolicy) GasLimit() uint64 {
	return p.constraints.GasLimit
}

func (p *ConflictAwarePolicy) NumWorkers() uint64 {
	return p.constraints.Workers
}
