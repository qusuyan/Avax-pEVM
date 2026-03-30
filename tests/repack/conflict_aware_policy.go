package repack

import "fmt"

// ConflictAwarePolicy implements the queue-based greedy repacking proposal from
// the design doc. It operates only on speculative metadata and remains
// isolated from the production miner path.
type ConflictAwarePolicy struct {
	constraints   Constraints
	pending       []Candidate
	visibleBlocks int
}

func (ConflictAwarePolicy) Name() string { return "conflict_aware" }

type queueState struct {
	workerID int
	gasUsed  uint64
	writeSet AccessSet
	txs      []PackedTx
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
	return &ConflictAwarePolicy{constraints: constraints}, nil
}

func (p *ConflictAwarePolicy) PushCandidate(candidate Candidate) ([]PackedBlock, error) {
	p.pending = append(p.pending, candidate)
	return nil, nil
}

func (p *ConflictAwarePolicy) EndSourceBlock() ([]PackedBlock, error) {
	p.visibleBlocks++
	if p.visibleBlocks < p.constraints.LookaheadBlocks {
		return nil, nil
	}
	block, err := p.emitRound()
	if err != nil {
		return nil, err
	}
	p.visibleBlocks = 0
	if block == nil {
		return nil, nil
	}
	return []PackedBlock{*block}, nil
}

func (p *ConflictAwarePolicy) Finish() ([]PackedBlock, error) {
	var out []PackedBlock
	for len(p.pending) > 0 {
		block, err := p.emitRound()
		if err != nil {
			return nil, err
		}
		if block == nil {
			break
		}
		out = append(out, *block)
	}
	return out, nil
}

func (p *ConflictAwarePolicy) emitRound() (*PackedBlock, error) {
	if len(p.pending) == 0 {
		return nil, nil
	}
	work := p.pending

	queues := make([]queueState, p.constraints.Workers)
	for i := range queues {
		queues[i] = queueState{
			workerID: i,
			writeSet: make(AccessSet),
		}
	}
	remaining := make([]Candidate, 0, len(work))
	placed := 0
	for _, cand := range work {
		if cand.Tx == nil {
			return nil, fmt.Errorf("nil tx at sequence %d", cand.Sequence)
		}
		gasLimit := cand.Tx.Gas()
		gasUsed := cand.Metadata.EffectiveGas(gasLimit)
		if gasLimit > p.constraints.QueueGasLimit {
			return nil, fmt.Errorf("tx %s gas limit %d exceeds queue gas limit %d", cand.Tx.Hash(), gasLimit, p.constraints.QueueGasLimit)
		}
		queueIdx, ok := pickQueue(queues, cand, gasLimit, p.constraints.QueueGasLimit)
		if !ok {
			remaining = append(remaining, cand)
			continue
		}
		q := &queues[queueIdx]
		start := q.gasUsed
		q.txs = append(q.txs, PackedTx{
			Candidate: cand,
			Placement: Placement{
				WorkerID: q.workerID,
				StartGas: start,
				EndGas:   start + gasUsed,
			},
		})
		q.gasUsed += gasUsed
		q.writeSet.AddAll(cand.Metadata.WriteSet)
		placed++
	}

	if placed == 0 {
		return nil, fmt.Errorf("unable to place any transaction in current round; first deferred tx=%s", remaining[0].Tx.Hash())
	}

	block := &PackedBlock{}
	for _, q := range queues {
		block.Txs = append(block.Txs, q.txs...)
		block.QueueGasUsed = append(block.QueueGasUsed, q.gasUsed)
	}
	block.SortByStartGas()
	p.pending = remaining

	return block, nil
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
			return 0, false
		}
		return best, true
	}

	best := -1
	for i := range queues {
		if gasLimit > queueGasLimit-queues[i].gasUsed {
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
