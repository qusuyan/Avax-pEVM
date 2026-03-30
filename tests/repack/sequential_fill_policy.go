package repack

import "fmt"

// SequentialFillPolicy preserves transaction order and fills blocks
// sequentially. Admission is based on tx gas limit, while consumed capacity is
// based on gas used.
type SequentialFillPolicy struct {
	constraints Constraints
	current     PackedBlock
	usedGas     uint64
}

func (SequentialFillPolicy) Name() string { return "sequential_fill" }

func NewSequentialFillPolicy(constraints Constraints) (*SequentialFillPolicy, error) {
	constraints, err := NormalizeConstraints(constraints)
	if err != nil {
		return nil, err
	}
	return &SequentialFillPolicy{constraints: constraints}, nil
}

func (p *SequentialFillPolicy) PushCandidate(cand Candidate) ([]PackedBlock, error) {
	if cand.Tx == nil {
		return nil, fmt.Errorf("nil tx at sequence %d", cand.Sequence)
	}
	var out []PackedBlock
	gasLimit := cand.Tx.Gas()
	gasUsed := cand.Metadata.EffectiveGas(gasLimit)
	if gasLimit > p.constraints.BlockGasLimit {
		return nil, fmt.Errorf("tx %s gas limit %d exceeds block gas limit %d", cand.Tx.Hash(), gasLimit, p.constraints.BlockGasLimit)
	}
	remainingGas := p.constraints.BlockGasLimit - p.usedGas
	if gasLimit > remainingGas {
		out = p.flush(out)
		remainingGas = p.constraints.BlockGasLimit
	}
	if gasLimit > remainingGas {
		return nil, fmt.Errorf("tx %s gas limit %d exceeds fresh block gas limit %d", cand.Tx.Hash(), gasLimit, p.constraints.BlockGasLimit)
	}
	tx := PackedTx{
		Candidate: cand,
		Placement: Placement{
			WorkerID: 0,
			StartGas: p.usedGas,
			EndGas:   p.usedGas + gasUsed,
		},
	}
	p.current.Txs = append(p.current.Txs, tx)
	p.usedGas += gasUsed
	return out, nil
}

func (p *SequentialFillPolicy) EndSourceBlock() ([]PackedBlock, error) {
	return nil, nil
}

func (p *SequentialFillPolicy) Finish() ([]PackedBlock, error) {
	return p.flush(nil), nil
}

func (p *SequentialFillPolicy) flush(out []PackedBlock) []PackedBlock {
	if len(p.current.Txs) == 0 {
		return out
	}
	out = append(out, p.current)
	p.current = PackedBlock{}
	p.usedGas = 0
	return out
}
