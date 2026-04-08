package repack

import (
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
)

type scriptedPolicy struct {
	gasLimit  uint64
	workers   uint64
	current   []*types.Transaction
	seqByHash map[common.Hash]uint64
	seen      map[uint64]int
	deferOnce map[uint64]bool
	emitOnSeq map[uint64]bool
	deferAlways map[uint64]bool
	pushCalls []uint64
	forceEmit int
}

func newScriptedPolicy() *scriptedPolicy {
	return &scriptedPolicy{
		gasLimit:  1_000_000,
		workers:   1,
		seqByHash: make(map[common.Hash]uint64),
		seen:      make(map[uint64]int),
		deferOnce: make(map[uint64]bool),
		emitOnSeq: make(map[uint64]bool),
		deferAlways: make(map[uint64]bool),
	}
}

func (p *scriptedPolicy) Name() string { return "scripted" }

func (p *scriptedPolicy) PushCandidate(candidate Candidate) (PushResult, error) {
	seq := candidate.Sequence
	p.pushCalls = append(p.pushCalls, seq)
	p.seqByHash[candidate.Tx.Hash()] = seq
	if p.emitOnSeq[seq] {
		delete(p.emitOnSeq, seq)
		block := p.flush()
		if block == nil {
			return PushResult{}, nil
		}
		return PushResult{Block: block, CandidateIncluded: false}, nil
	}
	p.seen[seq]++
	if p.deferAlways[seq] {
		return PushResult{CandidateIncluded: false}, nil
	}
	if p.deferOnce[seq] && p.seen[seq] == 1 {
		return PushResult{CandidateIncluded: false}, nil
	}
	p.current = append(p.current, candidate.Tx)
	return PushResult{CandidateIncluded: true}, nil
}

func (p *scriptedPolicy) ForceEmitCurrent() (*PackedBlock, error) {
	p.forceEmit++
	return p.flush(), nil
}

func (p *scriptedPolicy) flush() *PackedBlock {
	if len(p.current) == 0 {
		return nil
	}
	block := &PackedBlock{
		GasLimit: p.gasLimit,
		Txs:      make([]PackedTx, len(p.current)),
	}
	for i, tx := range p.current {
		block.Txs[i] = PackedTx{
			Candidate: Candidate{Tx: tx, Sequence: p.seqByHash[tx.Hash()]},
		}
	}
	p.current = nil
	return block
}

func (p *scriptedPolicy) GasLimit() uint64 { return p.gasLimit }

func (p *scriptedPolicy) NumWorkers() uint64 { return p.workers }

type fakeAssembler struct {
	current []*types.Transaction
	limits  []uint64
	emitted [][]uint64
}

func (a *fakeAssembler) observeCandidate(_ *Executor, tx *types.Transaction, sourceBlock uint64, sequence uint64) (Candidate, error) {
	return Candidate{
		Tx:          tx,
		SourceBlock: sourceBlock,
		Sequence:    sequence,
	}, nil
}

func (a *fakeAssembler) commitCandidate(candidate Candidate) error {
	a.current = append(a.current, candidate.Tx)
	return nil
}

func (a *fakeAssembler) setCurrentBlockGasLimit(gasLimit uint64) error {
	a.limits = append(a.limits, gasLimit)
	return nil
}

func (a *fakeAssembler) currentBlockGasLimit() uint64 {
	if len(a.limits) == 0 {
		return 0
	}
	return a.limits[len(a.limits)-1]
}

func (a *fakeAssembler) emitCurrent() (*types.Block, error) {
	if len(a.current) == 0 {
		return nil, nil
	}
	seqs := make([]uint64, len(a.current))
	for i, tx := range a.current {
		seqs[i] = tx.Nonce()
	}
	a.emitted = append(a.emitted, seqs)
	txs := append([]*types.Transaction(nil), a.current...)
	a.current = nil
	return types.NewBlockWithHeader(&types.Header{}).WithBody(types.Body{Transactions: txs}), nil
}

func (a *fakeAssembler) Close() error { return nil }

func newTestTx(nonce uint64) *types.Transaction {
	return types.NewTransaction(nonce, common.HexToAddress("0x1"), nil, 21_000, nil, nil)
}

func newTestTxWithNonce(nonce uint64) *types.Transaction {
	return newTestTx(nonce)
}

func TestRepackBuilderEndSourceBlockFlushesOnlyOnLookaheadBoundary(t *testing.T) {
	policy := newScriptedPolicy()
	assembler := &fakeAssembler{}
	builder := &RepackBuilder{
		policy:          policy,
		builder:         assembler,
		lookaheadBlocks: 2,
	}

	if out, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil {
		t.Fatalf("process first tx: %v", err)
	} else if len(out) != 0 {
		t.Fatalf("expected no emitted blocks after first tx, got %d", len(out))
	}

	if out, err := builder.EndSourceBlock(); err != nil {
		t.Fatalf("end source block 1: %v", err)
	} else if len(out) != 0 {
		t.Fatalf("expected no emitted blocks before boundary, got %d", len(out))
	}

	if out, err := builder.ProcessTx(newTestTx(1), 2, 1); err != nil {
		t.Fatalf("process second tx: %v", err)
	} else if len(out) != 0 {
		t.Fatalf("expected no emitted blocks before boundary flush, got %d", len(out))
	}

	out, err := builder.EndSourceBlock()
	if err != nil {
		t.Fatalf("end source block 2: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected exactly one emitted block at lookahead boundary, got %d", len(out))
	}
	if got := out[0].Block.Transactions().Len(); got != 2 {
		t.Fatalf("expected boundary block to contain 2 txs, got %d", got)
	}
	if got := out[0].Block.Transactions()[0].Nonce(); got != 0 {
		t.Fatalf("expected first tx nonce 0, got %d", got)
	}
	if got := out[0].Block.Transactions()[1].Nonce(); got != 1 {
		t.Fatalf("expected second tx nonce 1, got %d", got)
	}
	if policy.forceEmit != 1 {
		t.Fatalf("expected one force emission at boundary, got %d", policy.forceEmit)
	}
}

func TestRepackBuilderFinishForceEmitsAndReplaysPending(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferOnce[1] = true
	assembler := &fakeAssembler{}
	builder := &RepackBuilder{
		policy:          policy,
		builder:         assembler,
		lookaheadBlocks: 8,
	}

	for _, tx := range []struct {
		tx          *types.Transaction
		sourceBlock uint64
		sequence    uint64
	}{
		{newTestTx(0), 1, 0},
		{newTestTx(1), 1, 1},
		{newTestTx(2), 2, 2},
	} {
		out, err := builder.ProcessTx(tx.tx, tx.sourceBlock, tx.sequence)
		if err != nil {
			t.Fatalf("process tx %d: %v", tx.sequence, err)
		}
		if len(out) != 0 {
			t.Fatalf("expected no emitted blocks while building current block, got %d", len(out))
		}
	}

	if len(builder.pending) != 1 {
		t.Fatalf("expected one pending tx before finish, got %d", len(builder.pending))
	}

	out, err := builder.Finish()
	if err != nil {
		t.Fatalf("finish: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("expected two emitted blocks during finish, got %d", len(out))
	}

	first := out[0].Block.Transactions()
	if first.Len() != 2 {
		t.Fatalf("expected first finished block to contain 2 txs, got %d", first.Len())
	}
	if first[0].Nonce() != 0 || first[1].Nonce() != 2 {
		t.Fatalf("unexpected first finished block tx order: %d, %d", first[0].Nonce(), first[1].Nonce())
	}

	second := out[1].Block.Transactions()
	if second.Len() != 1 {
		t.Fatalf("expected second finished block to contain deferred tx, got %d", second.Len())
	}
	if second[0].Nonce() != 1 {
		t.Fatalf("expected deferred tx nonce 1 in second block, got %d", second[0].Nonce())
	}

	if policy.seen[1] != 2 {
		t.Fatalf("expected deferred tx to be retried during finish, saw %d attempts", policy.seen[1])
	}
	if policy.forceEmit == 0 {
		t.Fatalf("expected finish to force emit current work")
	}
	if len(builder.pending) != 0 {
		t.Fatalf("expected pending queue to be empty after finish, got %d", len(builder.pending))
	}
}

func TestRepackBuilderBoundaryDrainKeepsLastUnderfilledCurrentBlock(t *testing.T) {
	policy := newScriptedPolicy()
	// Defer sequence 1 once so it goes pending and gets replayed after boundary emit.
	policy.deferOnce[1] = true
	assembler := &fakeAssembler{}
	builder := &RepackBuilder{
		policy:          policy,
		builder:         assembler,
		lookaheadBlocks: 2,
	}

	if _, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil {
		t.Fatalf("process tx 0: %v", err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 1, 1); err != nil {
		t.Fatalf("process tx 1: %v", err)
	}
	if _, err := builder.EndSourceBlock(); err != nil {
		t.Fatalf("end source block 1: %v", err)
	}
	if out, err := builder.ProcessTx(newTestTx(2), 2, 2); err != nil {
		t.Fatalf("process tx 2: %v", err)
	} else if len(out) != 0 {
		t.Fatalf("expected no emission before boundary, got %d", len(out))
	}

	out, err := builder.EndSourceBlock()
	if err != nil {
		t.Fatalf("end source block 2: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected exactly one boundary emission, got %d", len(out))
	}
	if got := out[0].Block.Transactions().Len(); got != 2 {
		t.Fatalf("expected emitted boundary block to have 2 txs, got %d", got)
	}
	if out[0].Block.Transactions()[0].Nonce() != 0 || out[0].Block.Transactions()[1].Nonce() != 2 {
		t.Fatalf("unexpected boundary block tx order: %d, %d", out[0].Block.Transactions()[0].Nonce(), out[0].Block.Transactions()[1].Nonce())
	}
	if len(builder.pending) != 0 {
		t.Fatalf("expected pending queue empty after replay, got %d", len(builder.pending))
	}
	// Sequence 1 should be replayed into the new current block and kept there
	// (not force-emitted) because pending replay is exhausted.
	if len(assembler.current) != 1 {
		t.Fatalf("expected one tx kept in underfilled current block, got %d", len(assembler.current))
	}
	if assembler.current[0].Nonce() != 1 {
		t.Fatalf("expected deferred nonce 1 in current block, got %d", assembler.current[0].Nonce())
	}
}

func TestRepackBuilderFinishBestEffortLeavesPermanentlyDeferredPending(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferAlways[42] = true
	assembler := &fakeAssembler{}
	builder := &RepackBuilder{
		policy:          policy,
		builder:         assembler,
		lookaheadBlocks: 2,
	}

	// nonce intentionally differs from sequence to validate we do not collapse
	// ordering semantics in the test double.
	if _, err := builder.ProcessTx(newTestTxWithNonce(7), 1, 42); err != nil {
		t.Fatalf("process permanently deferred tx: %v", err)
	}

	out, err := builder.Finish()
	if err != nil {
		t.Fatalf("finish: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("expected no emitted blocks for permanently deferred pending, got %d", len(out))
	}
	if len(builder.pending) != 1 {
		t.Fatalf("expected pending to remain after best-effort finish, got %d", len(builder.pending))
	}
	if builder.pending[0].sequence != 42 {
		t.Fatalf("expected pending sequence 42, got %d", builder.pending[0].sequence)
	}
}

func TestRepackBuilderProcessTxEmissionReplaysPendingWithoutForceEmit(t *testing.T) {
	policy := newScriptedPolicy()
	// Emit current block when processing sequence 2 (defer current candidate).
	policy.emitOnSeq[2] = true

	assembler := &fakeAssembler{}
	builder := &RepackBuilder{
		policy:          policy,
		builder:         assembler,
		lookaheadBlocks: 8, // avoid boundary-driven drain/force emit
	}

	if out, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil {
		t.Fatalf("process tx 0: %v", err)
	} else if len(out) != 0 {
		t.Fatalf("expected no emitted blocks after tx 0, got %d", len(out))
	}

	if out, err := builder.ProcessTx(newTestTx(1), 1, 1); err != nil {
		t.Fatalf("process tx 1: %v", err)
	} else if len(out) != 0 {
		t.Fatalf("expected no emitted blocks after tx 1, got %d", len(out))
	}

	out, err := builder.ProcessTx(newTestTx(2), 2, 2)
	if err != nil {
		t.Fatalf("process tx 2: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected exactly one emitted block from normal push path, got %d", len(out))
	}
	if got := out[0].Block.Transactions().Len(); got != 2 {
		t.Fatalf("expected emitted block to contain tx 0 and tx 1, got %d txs", got)
	}
	if out[0].Block.Transactions()[0].Nonce() != 0 || out[0].Block.Transactions()[1].Nonce() != 1 {
		t.Fatalf("unexpected emitted tx order: %d, %d", out[0].Block.Transactions()[0].Nonce(), out[0].Block.Transactions()[1].Nonce())
	}

	// Pending replay should include tx 2 into the new current block, but not force-emit it.
	if policy.forceEmit != 0 {
		t.Fatalf("expected no force emit during normal ProcessTx emission path, got %d", policy.forceEmit)
	}
	if len(builder.pending) != 0 {
		t.Fatalf("expected pending queue to be drained after replay, got %d", len(builder.pending))
	}
	if len(assembler.current) != 1 {
		t.Fatalf("expected new current block to hold replayed tx 2 without emission, got %d txs", len(assembler.current))
	}
	if assembler.current[0].Nonce() != 2 {
		t.Fatalf("expected replayed tx nonce 2 in current block, got %d", assembler.current[0].Nonce())
	}
}

func TestRepackBuilderWidenCurrentBlockGasLimitForLargeTx(t *testing.T) {
	policy := newScriptedPolicy()
	policy.workers = 3
	assembler := &fakeAssembler{}
	builder := &RepackBuilder{
		policy:          policy,
		builder:         assembler,
		lookaheadBlocks: 4,
	}

	largeGas := uint64(120_000)
	tx := types.NewTransaction(0, common.HexToAddress("0x1"), nil, largeGas, nil, nil)
	out, err := builder.ProcessTx(tx, 1, 0)
	if err != nil {
		t.Fatalf("process large tx: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("expected no immediate emission, got %d", len(out))
	}
	if len(assembler.limits) == 0 {
		t.Fatalf("expected gas-limit widening to be recorded")
	}
	want := largeGas * policy.workers
	if got := assembler.limits[len(assembler.limits)-1]; got != want {
		t.Fatalf("unexpected widened gas limit: got %d, want %d", got, want)
	}
}
