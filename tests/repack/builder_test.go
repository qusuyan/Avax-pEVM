package repack

import (
	"encoding/binary"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
)

type scriptedPolicy struct {
	gasLimit     uint64
	workers      uint64
	current      []*types.Transaction
	seqByHash    map[common.Hash]uint64
	seen         map[uint64]int
	deferOnce    map[uint64]bool
	emitOnSeq    map[uint64]bool
	deferAlways  map[uint64]bool
	reverseFlush bool
	// flushEvery, when > 0, makes the policy emit its current block once it holds
	// that many transactions: the candidate that would exceed the limit triggers a
	// flush and is itself deferred (mirroring sequential_fill's fill-then-emit).
	flushEvery int
	pushCalls  []uint64
	forceEmit  int
}

func newScriptedPolicy() *scriptedPolicy {
	return &scriptedPolicy{
		gasLimit:    1_000_000,
		workers:     1,
		seqByHash:   make(map[common.Hash]uint64),
		seen:        make(map[uint64]int),
		deferOnce:   make(map[uint64]bool),
		emitOnSeq:   make(map[uint64]bool),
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
		return PushResult{EmittedBlock: block, CandidateIncluded: false}, nil
	}
	p.seen[seq]++
	if p.deferAlways[seq] {
		return PushResult{CandidateIncluded: false}, nil
	}
	if p.deferOnce[seq] && p.seen[seq] == 1 {
		return PushResult{CandidateIncluded: false}, nil
	}
	if p.flushEvery > 0 && len(p.current) >= p.flushEvery {
		// Block is "full": emit the current block and defer this candidate.
		block := p.flush()
		if block == nil {
			return PushResult{}, nil
		}
		return PushResult{EmittedBlock: block, CandidateIncluded: false}, nil
	}
	p.current = append(p.current, candidate.Tx)
	return PushResult{CandidateIncluded: true}, nil
}

func (p *scriptedPolicy) ForceEmitCurrent() (*PackedBlock, *blockexecutor.Schedule, error) {
	p.forceEmit++
	return p.flush(), nil, nil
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
		if p.reverseFlush {
			tx = p.current[len(p.current)-1-i]
		}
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
	current             []*types.Transaction
	limits              []uint64
	emitted             [][]uint64
	observeCount        map[uint64]int
	currentLenAtObserve map[uint64][]int
	// senderBySeq optionally overrides the per-sequence sender, so a test can route
	// multiple sequences to the same sender and exercise same-sender (nonce-order /
	// suffix) behavior end-to-end. When a sequence is absent, the default distinct-
	// per-sequence sender is used.
	senderBySeq map[uint64]common.Address
	// metadataBySeq optionally supplies per-sequence read/write sets (and gas), so a
	// test can shape RAW conflicts for conflict-aware policies end-to-end. Absent
	// sequences get zero-valued metadata (no conflicts).
	metadataBySeq map[uint64]TxMetadata
}

func (a *fakeAssembler) ObserveCandidate(tx *types.Transaction, batchID uint64, sequence uint64) (Candidate, error) {
	if a.observeCount == nil {
		a.observeCount = make(map[uint64]int)
	}
	if a.currentLenAtObserve == nil {
		a.currentLenAtObserve = make(map[uint64][]int)
	}
	a.observeCount[sequence]++
	a.currentLenAtObserve[sequence] = append(a.currentLenAtObserve[sequence], len(a.current))
	// A distinct sender per candidate keeps the (now default-on) per-sender
	// ordering guard inert for these builder-mechanics tests; sender-ordering
	// behavior is covered by builder_sender_order_test.go. Tests that need
	// same-sender behavior set senderBySeq to override specific sequences.
	var sender common.Address
	if s, ok := a.senderBySeq[sequence]; ok {
		sender = s
	} else {
		binary.BigEndian.PutUint64(sender[:8], sequence+1)
	}
	return Candidate{
		Tx:       tx,
		Metadata: a.metadataBySeq[sequence],
		BatchID:  batchID,
		Sequence: sequence,
		Sender:   sender,
	}, nil
}

func (a *fakeAssembler) CommitCandidate(candidate Candidate) error {
	a.current = append(a.current, candidate.Tx)
	return nil
}

func (a *fakeAssembler) SetCurrentBlockGasLimit(gasLimit uint64) error {
	a.limits = append(a.limits, gasLimit)
	return nil
}

func (a *fakeAssembler) CurrentBlockGasLimit() uint64 {
	if len(a.limits) == 0 {
		return 0
	}
	return a.limits[len(a.limits)-1]
}

func (a *fakeAssembler) EmitCurrent(packed *PackedBlock, schedule *blockexecutor.Schedule) (*types.Block, error) {
	_ = schedule
	if len(a.current) == 0 {
		return nil, nil
	}
	txs := append([]*types.Transaction(nil), a.current...)
	if packed != nil {
		txs = packed.Transactions()
	}
	seqs := make([]uint64, len(txs))
	for i, tx := range txs {
		seqs[i] = tx.Nonce()
	}
	a.emitted = append(a.emitted, seqs)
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

func newTestTxnBatchBuilder(policy Policy, assembler TxnBatchAssembler, lookaheadBatches uint) *TxnBatchBuilder {
	return NewTxnBatchBuilder(policy, assembler, lookaheadBatches)
}

func TestTxnBatchBuilderEndTxnBatchFlushesOnlyOnLookaheadBoundary(t *testing.T) {
	policy := newScriptedPolicy()
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 2)

	if out, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil {
		t.Fatalf("process first tx: %v", err)
	} else if len(out) != 0 {
		t.Fatalf("expected no emitted blocks after first tx, got %d", len(out))
	}

	if out, err := builder.EndTxnBatch(1); err != nil {
		t.Fatalf("end transaction batch 1: %v", err)
	} else if len(out) != 0 {
		t.Fatalf("expected no emitted blocks before boundary, got %d", len(out))
	}

	if out, err := builder.ProcessTx(newTestTx(1), 2, 1); err != nil {
		t.Fatalf("process second tx: %v", err)
	} else if len(out) != 0 {
		t.Fatalf("expected no emitted blocks before boundary flush, got %d", len(out))
	}

	out, err := builder.EndTxnBatch(2)
	if err != nil {
		t.Fatalf("end transaction batch 2: %v", err)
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

func TestTxnBatchBuilderFinishForceEmitsAndReplaysPending(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferOnce[1] = true
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 8)

	for _, tx := range []struct {
		tx       *types.Transaction
		batchID  uint64
		sequence uint64
	}{
		{newTestTx(0), 1, 0},
		{newTestTx(1), 1, 1},
		{newTestTx(2), 2, 2},
	} {
		out, err := builder.ProcessTx(tx.tx, tx.batchID, tx.sequence)
		if err != nil {
			t.Fatalf("process tx %d: %v", tx.sequence, err)
		}
		if len(out) != 0 {
			t.Fatalf("expected no emitted blocks while building current block, got %d", len(out))
		}
	}

	if builder.pending.len() != 1 {
		t.Fatalf("expected one pending tx before finish, got %d", builder.pending.len())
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
	if builder.pending.len() != 0 {
		t.Fatalf("expected pending queue to be empty after finish, got %d", builder.pending.len())
	}
}

func TestTxnBatchBuilderEmitsPolicyOrder(t *testing.T) {
	policy := newScriptedPolicy()
	policy.reverseFlush = true
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 1)

	if _, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil {
		t.Fatalf("process tx 0: %v", err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 1, 1); err != nil {
		t.Fatalf("process tx 1: %v", err)
	}

	out, err := builder.EndTxnBatch(1)
	if err != nil {
		t.Fatalf("end transaction batch: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected one emitted block, got %d", len(out))
	}
	if out[0].Block.Transactions()[0].Nonce() != 1 || out[0].Block.Transactions()[1].Nonce() != 0 {
		t.Fatalf("expected emitted block to follow policy order [1 0], got [%d %d]",
			out[0].Block.Transactions()[0].Nonce(),
			out[0].Block.Transactions()[1].Nonce(),
		)
	}
}

func TestPackedBlockBuilderReordersReceiptsWithPolicyOrder(t *testing.T) {
	first := newTestTx(0)
	second := newTestTx(1)
	builder := &packedBlockBuilder{
		txs: []*types.Transaction{first, second},
	}
	packed := &PackedBlock{
		Txs: []PackedTx{
			{Candidate: Candidate{
				Tx:       second,
				Sequence: 1,
				receipt: &types.Receipt{
					GasUsed:           20,
					CumulativeGasUsed: 30,
					TransactionIndex:  1,
					Logs:              []*types.Log{{TxIndex: 1}},
				},
			}},
			{Candidate: Candidate{
				Tx:       first,
				Sequence: 0,
				receipt: &types.Receipt{
					GasUsed:           10,
					CumulativeGasUsed: 10,
					TransactionIndex:  0,
					Logs:              []*types.Log{{TxIndex: 0}},
				},
			}},
		},
	}

	if err := builder.applyPackedOrder(packed); err != nil {
		t.Fatalf("order current by packed block: %v", err)
	}
	if builder.txs[0] != second || builder.txs[1] != first {
		t.Fatalf("unexpected tx order after reorder")
	}
	if builder.receipts[0].TransactionIndex != 0 || builder.receipts[1].TransactionIndex != 1 {
		t.Fatalf("unexpected receipt tx indices: %d, %d", builder.receipts[0].TransactionIndex, builder.receipts[1].TransactionIndex)
	}
	if builder.receipts[0].CumulativeGasUsed != 20 || builder.receipts[1].CumulativeGasUsed != 30 {
		t.Fatalf("unexpected cumulative gas: %d, %d", builder.receipts[0].CumulativeGasUsed, builder.receipts[1].CumulativeGasUsed)
	}
	if builder.receipts[0].Logs[0].TxIndex != 0 || builder.receipts[1].Logs[0].TxIndex != 1 {
		t.Fatalf("unexpected log tx indices: %d, %d", builder.receipts[0].Logs[0].TxIndex, builder.receipts[1].Logs[0].TxIndex)
	}
}

func TestTxnBatchBuilderBoundaryDrainKeepsLastUnderfilledCurrentBlock(t *testing.T) {
	policy := newScriptedPolicy()
	// Defer sequence 1 once so it goes pending and gets replayed after boundary emit.
	policy.deferOnce[1] = true
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 2)

	if _, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil {
		t.Fatalf("process tx 0: %v", err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 1, 1); err != nil {
		t.Fatalf("process tx 1: %v", err)
	}
	if _, err := builder.EndTxnBatch(1); err != nil {
		t.Fatalf("end transaction batch 1: %v", err)
	}
	if out, err := builder.ProcessTx(newTestTx(2), 2, 2); err != nil {
		t.Fatalf("process tx 2: %v", err)
	} else if len(out) != 0 {
		t.Fatalf("expected no emission before boundary, got %d", len(out))
	}

	out, err := builder.EndTxnBatch(2)
	if err != nil {
		t.Fatalf("end transaction batch 2: %v", err)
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
	if builder.pending.len() != 0 {
		t.Fatalf("expected pending queue empty after replay, got %d", builder.pending.len())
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

func TestTxnBatchBuilderFinishBestEffortLeavesPermanentlyDeferredPending(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferAlways[42] = true
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 2)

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
	if builder.pending.len() != 1 {
		t.Fatalf("expected pending to remain after best-effort finish, got %d", builder.pending.len())
	}
	if builder.pending.ready[0].sequence != 42 {
		t.Fatalf("expected pending sequence 42, got %d", builder.pending.ready[0].sequence)
	}
}

func TestTxnBatchBuilderProcessTxEmissionReplaysPendingWithoutForceEmit(t *testing.T) {
	policy := newScriptedPolicy()
	// Emit current block when processing sequence 2 (defer current candidate).
	policy.emitOnSeq[2] = true

	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 8) // avoid boundary-driven drain/force emit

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
	if builder.pending.len() != 0 {
		t.Fatalf("expected pending queue to be drained after replay, got %d", builder.pending.len())
	}
	if len(assembler.current) != 1 {
		t.Fatalf("expected new current block to hold replayed tx 2 without emission, got %d txs", len(assembler.current))
	}
	if assembler.current[0].Nonce() != 2 {
		t.Fatalf("expected replayed tx nonce 2 in current block, got %d", assembler.current[0].Nonce())
	}
}

func TestTxnBatchBuilderReExecutesConflictDeferredTxOnFreshStateAfterEmission(t *testing.T) {
	policy := newScriptedPolicy()
	// Simulate a conflict-style deferral: tx 1 is deferred on first observation.
	// After the current block is emitted (triggered by tx 2), pending replay
	// must re-observe tx 1 against the freshly created BlockState before
	// including it in the new current block.
	policy.deferOnce[1] = true
	policy.emitOnSeq[2] = true

	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 8)

	if out, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil {
		t.Fatalf("process tx 0: %v", err)
	} else if len(out) != 0 {
		t.Fatalf("expected no emission after tx 0, got %d", len(out))
	}

	if out, err := builder.ProcessTx(newTestTx(1), 1, 1); err != nil {
		t.Fatalf("process tx 1: %v", err)
	} else if len(out) != 0 {
		t.Fatalf("expected no emission after deferring tx 1, got %d", len(out))
	}
	if builder.pending.len() != 1 {
		t.Fatalf("expected tx 1 in pending after conflict-style deferral, got %d pending", builder.pending.len())
	}
	if policy.seen[1] != 1 {
		t.Fatalf("expected tx 1 observed exactly once before emission, got %d", policy.seen[1])
	}

	out, err := builder.ProcessTx(newTestTx(2), 1, 2)
	if err != nil {
		t.Fatalf("process tx 2: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected exactly one emitted block from emission path, got %d", len(out))
	}
	if got := out[0].Block.Transactions().Len(); got != 1 {
		t.Fatalf("expected emitted block to contain only tx 0, got %d txs", got)
	}
	if out[0].Block.Transactions()[0].Nonce() != 0 {
		t.Fatalf("expected emitted block to contain tx 0, got nonce %d", out[0].Block.Transactions()[0].Nonce())
	}

	if policy.seen[1] != 2 {
		t.Fatalf("expected deferred tx 1 to be re-executed (seen=2), got %d", policy.seen[1])
	}
	if assembler.observeCount[1] != 2 {
		t.Fatalf("expected tx 1 to be re-observed via the assembler boundary, got %d ObserveCandidate calls", assembler.observeCount[1])
	}
	// First observation happened with [tx 0] already in the current block; the
	// retry must observe against the fresh (empty) BlockState created after emission.
	lensAtObserve := assembler.currentLenAtObserve[1]
	if len(lensAtObserve) != 2 {
		t.Fatalf("expected two observation events for tx 1, got %d", len(lensAtObserve))
	}
	if lensAtObserve[1] != 0 {
		t.Fatalf("expected tx 1 retry to observe an empty current block (fresh state), got len=%d", lensAtObserve[1])
	}
	if builder.pending.len() != 0 {
		t.Fatalf("expected pending drained after fresh-state replay, got %d", builder.pending.len())
	}
	if len(assembler.current) != 2 {
		t.Fatalf("expected fresh current block to hold tx 1 and tx 2 after replay, got %d", len(assembler.current))
	}
	if assembler.current[0].Nonce() != 1 || assembler.current[1].Nonce() != 2 {
		t.Fatalf("unexpected fresh current contents: nonces %d, %d", assembler.current[0].Nonce(), assembler.current[1].Nonce())
	}
}

func TestTxnBatchBuilderWidenCurrentBlockGasLimitForLargeTx(t *testing.T) {
	policy := newScriptedPolicy()
	policy.workers = 3
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 4)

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
	// The widened per-worker budget reserves room for the execution task plus the
	// validation task (placed at eEnd+1, spanning validationGasPerTx); see
	// pushCandidate's minSingletonGas.
	want := (largeGas + 1 + validationGasPerTx) * policy.workers
	if got := assembler.limits[len(assembler.limits)-1]; got != want {
		t.Fatalf("unexpected widened gas limit: got %d, want %d", got, want)
	}
}
