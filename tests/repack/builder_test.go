package repack

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
)

type scriptedPolicy struct {
	gasLimit uint64
	workers  uint64
	// current holds whole candidates, as every shipped policy does, so the
	// builder's stamps (BatchID, ...) survive into the emitted block and a
	// replica filler (same hash and nonce as its original) stays distinguishable.
	current     []Candidate
	seen        map[uint64]int
	deferOnce   map[uint64]bool
	emitOnSeq   map[uint64]bool
	deferAlways map[uint64]bool
	// deferWhileNonEmpty defers the candidate, without emitting, whenever the
	// current block is non-empty, and admits it into an empty block. It models a
	// policy that declines a no-fit candidate instead of sealing on it (the
	// cross-worker emit-trigger probe), so a test can reach the "stale pending tx
	// needs a fresh block" path where the young open block is force-sealed.
	deferWhileNonEmpty map[uint64]bool
	reverseFlush       bool
	// flushEvery, when > 0, makes the policy emit its current block once it holds
	// that many transactions: the candidate that would exceed the limit triggers a
	// flush and is itself deferred (mirroring sequential_fill's fill-then-emit).
	flushEvery int
	pushCalls  []uint64
	forceEmit  int
	// retryCalls records the sequences offered through RetryPushCandidate; only
	// retryScriptedPolicy exposes that method.
	retryCalls []uint64
}

// retryScriptedPolicy is a scriptedPolicy that also implements
// PendingBeforeEmitFiller, with the same scripted admission on the retry entry
// point, so tests can tell which entry point the builder used.
type retryScriptedPolicy struct{ *scriptedPolicy }

func (p retryScriptedPolicy) RetryPushCandidate(candidate Candidate) (PushResult, error) {
	p.retryCalls = append(p.retryCalls, candidate.Sequence)
	return p.scriptedPolicy.PushCandidate(candidate)
}

func newScriptedPolicy() *scriptedPolicy {
	return &scriptedPolicy{
		gasLimit:           1_000_000,
		workers:            1,
		seen:               make(map[uint64]int),
		deferOnce:          make(map[uint64]bool),
		emitOnSeq:          make(map[uint64]bool),
		deferAlways:        make(map[uint64]bool),
		deferWhileNonEmpty: make(map[uint64]bool),
	}
}

func (p *scriptedPolicy) Name() string { return "scripted" }

func (p *scriptedPolicy) PushCandidate(candidate Candidate) (PushResult, error) {
	seq := candidate.Sequence
	p.pushCalls = append(p.pushCalls, seq)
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
	if p.deferWhileNonEmpty[seq] && len(p.current) > 0 {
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
	p.current = append(p.current, candidate)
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
	for i, candidate := range p.current {
		if p.reverseFlush {
			candidate = p.current[len(p.current)-1-i]
		}
		block.Txs[i] = PackedTx{Candidate: candidate}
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
	// observedBatch records, per sequence, the batch ID handed to each
	// observation (a filler carries the fillerBatchID sentinel at every offer).
	observedBatch map[uint64][]uint64
	// senderBySeq optionally overrides the per-sequence sender, so a test can route
	// multiple sequences to the same sender and exercise same-sender (nonce-order /
	// suffix) behavior end-to-end. When a sequence is absent, the default distinct-
	// per-sequence sender is used.
	senderBySeq map[uint64]common.Address
	// senderByTx overrides the sender for a specific transaction, checked before
	// senderBySeq. Fillers are stamped with a sequence only on their first offer,
	// so filler tests pin senders by transaction instead.
	senderByTx map[*types.Transaction]common.Address
	// signer, when set, recovers the sender of any transaction not pinned by
	// senderByTx, for tests that feed real signed transactions (the replica
	// filler source recovers senders the same way and the builder compares).
	signer types.Signer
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
	if a.observedBatch == nil {
		a.observedBatch = make(map[uint64][]uint64)
	}
	a.observeCount[sequence]++
	a.currentLenAtObserve[sequence] = append(a.currentLenAtObserve[sequence], len(a.current))
	a.observedBatch[sequence] = append(a.observedBatch[sequence], batchID)
	// A distinct sender per candidate keeps the (now default-on) per-sender
	// ordering guard inert for these builder-mechanics tests; sender-ordering
	// behavior is covered by builder_sender_order_test.go. Tests that need
	// same-sender behavior set senderBySeq to override specific sequences.
	var sender common.Address
	if s, ok := a.senderByTx[tx]; ok {
		sender = s
	} else if s, ok := a.senderBySeq[sequence]; ok {
		sender = s
	} else if a.signer != nil {
		s, err := types.Sender(a.signer, tx)
		if err != nil {
			return Candidate{}, err
		}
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

// CurrentBlockHeight numbers blocks from 1 in emission order.
func (a *fakeAssembler) CurrentBlockHeight() uint64 {
	return uint64(len(a.emitted)) + 1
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

// TestTxnBatchBuilderEndTxnBatchFlushesOnlyWhenATxReachesMaxAge pins the age
// rule with L=2 under EmissionMaxAgeAll (the aging transaction sits in the open
// block, which the pending scope never ages): batch 1 is not stale at boundary 1
// (cutoff 0), so nothing is emitted there; it is stale at boundary 2 (cutoff
// 1), which seals [0 1].
func TestTxnBatchBuilderEndTxnBatchFlushesOnlyWhenATxReachesMaxAge(t *testing.T) {
	policy := newScriptedPolicy()
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 2)
	if err := builder.SetEmissionMode(EmissionMaxAgeAll); err != nil {
		t.Fatalf("set mode: %v", err)
	}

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
		t.Fatalf("expected exactly one emitted block once batch 1 reached max age, got %d", len(out))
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
		tx      *types.Transaction
		batchID uint64
		index   int
	}{
		{newTestTx(0), 1, 0},
		{newTestTx(1), 1, 1},
		{newTestTx(2), 2, 0},
	} {
		out, err := builder.ProcessTx(tx.tx, tx.batchID, tx.index)
		if err != nil {
			t.Fatalf("process tx %d: %v", tx.tx.Nonce(), err)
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
	if err := builder.SetEmissionMode(EmissionMaxAgeAll); err != nil { // L=1: seal the open block at the boundary
		t.Fatalf("set mode: %v", err)
	}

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

// TestTxnBatchBuilderBoundaryStalePendingPulledIntoOpenBlock checks the
// max-age boundary on a deferred transaction under the default mode: at the
// boundary where pending tx 1 (batch 1) reaches max age, it is pulled into the
// current block, which stays open as [0 2 1]; nothing is sealed, since the
// block's own age does not count.
func TestTxnBatchBuilderBoundaryStalePendingPulledIntoOpenBlock(t *testing.T) {
	policy := newScriptedPolicy()
	// Defer sequence 1 once so it goes pending and gets replayed at the boundary.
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
	if len(out) != 0 {
		t.Fatalf("expected no emission (the current block stays open), got %d", len(out))
	}
	if policy.forceEmit != 0 {
		t.Fatalf("expected no force emission, got %d", policy.forceEmit)
	}
	if got := nonces(assembler.current); !slices.Equal(got, []uint64{0, 2, 1}) {
		t.Fatalf("expected the open block [0 2 1] (stale tx 1 pulled in), got %v", got)
	}
	if builder.pending.len() != 0 {
		t.Fatalf("expected pending queue empty after the boundary, got %d", builder.pending.len())
	}
}

func TestTxnBatchBuilderFinishBestEffortLeavesPermanentlyDeferredPending(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferAlways[0] = true // the builder assigns the first tx sequence 0
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 2)

	// nonce and index intentionally differ from the sequence to validate we do
	// not collapse ordering semantics in the test double.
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
	if e := builder.pending.ready[0]; e.sequence != 0 || e.sourceIndex != 42 || e.tx.Nonce() != 7 {
		t.Fatalf("expected pending (sequence 0, index 42, nonce 7), got (%d, %d, %d)", e.sequence, e.sourceIndex, e.tx.Nonce())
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

// TestTxnBatchBuilderTracksOpenOldestBatch pins the open-block age tracker: it
// is MaxUint64 while the open block is empty, the minimum origin batch over the
// committed transactions otherwise, and it resets on every emission, natural or
// forced. It also isolates the open-block leg of hasStale (pending is empty).
func TestTxnBatchBuilderTracksOpenOldestBatch(t *testing.T) {
	policy := newScriptedPolicy()
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 1000)

	if got := builder.currentBlockOldestBatch; got != math.MaxUint64 {
		t.Fatalf("expected initial currentBlockOldestBatch MaxUint64, got %d", got)
	}
	if _, err := builder.ProcessTx(newTestTx(0), 3, 0); err != nil {
		t.Fatalf("process tx 0: %v", err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 5, 1); err != nil {
		t.Fatalf("process tx 1: %v", err)
	}
	if got := builder.currentBlockOldestBatch; got != 3 {
		t.Fatalf("expected currentBlockOldestBatch 3 after batches 3,5, got %d", got)
	}
	// Pending is empty, so these exercise the open-block leg of hasStale alone.
	if builder.hasStale(2, scopeAll) {
		t.Fatalf("expected hasStale(2) false from the open block alone")
	}
	if !builder.hasStale(3, scopeAll) {
		t.Fatalf("expected hasStale(3) true from the open block alone")
	}

	// Forced emission resets the tracker.
	emitted, err := builder.forceEmitCurrentBlock()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if emitted == nil {
		t.Fatalf("expected a forced block, got none")
	}
	if got := builder.currentBlockOldestBatch; got != math.MaxUint64 {
		t.Fatalf("expected currentBlockOldestBatch MaxUint64 after forced emit, got %d", got)
	}
	if _, err := builder.ProcessTx(newTestTx(2), 7, 2); err != nil {
		t.Fatalf("process tx 2: %v", err)
	}
	if got := builder.currentBlockOldestBatch; got != 7 {
		t.Fatalf("expected currentBlockOldestBatch 7 after batch 7, got %d", got)
	}

	// A natural emission (policy seals on tx 3's push, deferring tx 3) resets it
	// too; the deferred tx 3 is then replayed into the fresh block, so the
	// tracker lands on its batch (8), not on 7 (no reset) or MaxUint64 (no replay).
	policy.emitOnSeq[3] = true
	out, err := builder.ProcessTx(newTestTx(3), 8, 3)
	if err != nil {
		t.Fatalf("process tx 3: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected one natural emission on tx 3, got %d", len(out))
	}
	if got := builder.currentBlockOldestBatch; got != 8 {
		t.Fatalf("expected currentBlockOldestBatch 8 after natural emit and replay, got %d", got)
	}
}

// TestTxnBatchBuilderHasStaleSeesPending checks the pending leg of hasStale: a
// deferred transaction ages in pending without touching the open-block tracker,
// and keeps being reported after the open block is sealed. The open-block leg
// is isolated in TestTxnBatchBuilderTracksOpenOldestBatch, and the scope
// distinction in TestTxnBatchBuilderHasStaleScope.
func TestTxnBatchBuilderHasStaleSeesPending(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferAlways[0] = true
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 1000)

	if builder.hasStale(math.MaxUint64-1, scopeAll) {
		t.Fatalf("expected hasStale false on an empty builder")
	}
	if _, err := builder.ProcessTx(newTestTx(0), 4, 0); err != nil { // deferred
		t.Fatalf("process tx 0: %v", err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 6, 1); err != nil { // included
		t.Fatalf("process tx 1: %v", err)
	}
	if got := builder.currentBlockOldestBatch; got != 6 {
		t.Fatalf("expected currentBlockOldestBatch 6 (deferred tx ignored), got %d", got)
	}
	if builder.hasStale(3, scopeAll) {
		t.Fatalf("expected hasStale(3) false: nothing from batch <= 3")
	}
	if !builder.hasStale(4, scopeAll) {
		t.Fatalf("expected hasStale(4) true via pending tx 0 (batch 4)")
	}
	if !builder.hasStale(6, scopeAll) {
		t.Fatalf("expected hasStale(6) true (open block and pending both stale)")
	}

	emitted, err := builder.forceEmitCurrentBlock()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if emitted == nil {
		t.Fatalf("expected a forced block, got none")
	}
	if got := builder.currentBlockOldestBatch; got != math.MaxUint64 {
		t.Fatalf("expected currentBlockOldestBatch MaxUint64 after forced emit, got %d", got)
	}
	if !builder.hasStale(4, scopeAll) {
		t.Fatalf("expected hasStale(4) still true from pending after the seal")
	}
	if builder.hasStale(3, scopeAll) {
		t.Fatalf("expected hasStale(3) false after the seal")
	}
}

// TestTxnBatchBuilderHasStaleScope pins the scope distinction: with a stale open
// block and young pending, scopePending reports nothing stale while scopeAll
// does; with stale pending both scopes report it.
func TestTxnBatchBuilderHasStaleScope(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferAlways[1] = true
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 1000)

	if _, err := builder.ProcessTx(newTestTx(0), 2, 0); err != nil { // included, batch 2
		t.Fatalf("process tx 0: %v", err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 9, 1); err != nil { // pending, batch 9
		t.Fatalf("process tx 1: %v", err)
	}
	if builder.hasStale(5, scopePending) {
		t.Fatalf("expected the pending scope to ignore the stale open block")
	}
	if !builder.hasStale(5, scopeAll) {
		t.Fatalf("expected the all scope to see the stale open block")
	}
	if !builder.hasStale(9, scopePending) || !builder.hasStale(9, scopeAll) {
		t.Fatalf("expected both scopes to see the stale pending tx")
	}
}

// TestTxnBatchBuilderReplayPendingOneBlockStopsAfterEmit checks the per-block
// replay primitive on a non-filler policy: it replays the whole pending queue in
// retry order and returns as soon as the policy seals a block, so the caller can
// re-run it against the fresh block.
func TestTxnBatchBuilderReplayPendingOneBlockStopsAfterEmit(t *testing.T) {
	policy := newScriptedPolicy()
	policy.flushEvery = 2 // a block holds two txs, the third seals it
	policy.deferOnce[1] = true
	policy.deferOnce[2] = true
	policy.deferOnce[3] = true
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 1000)

	if _, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil { // included
		t.Fatalf("process tx 0: %v", err)
	}
	for seq := uint64(1); seq <= 3; seq++ { // all deferred once
		if _, err := builder.ProcessTx(newTestTx(seq), 1, int(seq)); err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		}
	}
	if got := builder.pending.len(); got != 3 {
		t.Fatalf("expected 3 pending, got %d", got)
	}

	// Run 1: tx 1 fills the open block [0 1]; tx 2 overflows it, sealing [0 1]
	// naturally, and the replay stops there with tx 2 restored and tx 3 untouched.
	pushesBefore := len(policy.pushCalls)
	out, err := builder.replayPendingOneBlock()
	if err != nil {
		t.Fatalf("replayPendingOneBlock: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected exactly one emitted block (stop after emit), got %d", len(out))
	}
	if out[0].Forced {
		t.Fatalf("expected the overflow emission to be natural, got forced")
	}
	if got := nonces(out[0].Block.Transactions()); !slices.Equal(got, []uint64{0, 1}) {
		t.Fatalf("expected sealed block [0 1], got %v", got)
	}
	if got := builder.pending.len(); got != 2 {
		t.Fatalf("expected tx 2 and tx 3 still pending, got %d", got)
	}
	if got := policy.pushCalls[pushesBefore:]; !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("expected the replay to offer [1 2] in FIFO order, got %v", got)
	}

	// Run 2 against the fresh block: tx 2 and tx 3 are placed, nothing seals.
	pushesBefore = len(policy.pushCalls)
	out, err = builder.replayPendingOneBlock()
	if err != nil {
		t.Fatalf("second replayPendingOneBlock: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("expected no emission on the second run, got %d", len(out))
	}
	if got := policy.pushCalls[pushesBefore:]; !slices.Equal(got, []uint64{2, 3}) {
		t.Fatalf("expected [2 3] offered on the second run, got %v", got)
	}
	if got := nonces(assembler.current); !slices.Equal(got, []uint64{2, 3}) {
		t.Fatalf("expected the fresh block to hold [2 3], got %v", got)
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending empty, got %d", got)
	}
}

// TestTxnBatchBuilderMaxAgeInvariantEndToEnd drives real policies through the
// builder over a synthetic stream with same-sender chains, overlapping keys and
// mixed gas, and checks the max-age guarantee on every emitted block: with D the
// ID of the most recent EndTxnBatch that has returned, every emitted transaction
// satisfies BatchID + L > D + 1 (a transaction from block B is sealed before block
// B + L is fed). It also checks per-sender order within each block and that every
// fed transaction is emitted exactly once.
//
// Each policy and L runs under both max-age modes. Under EmissionMaxAgeAll the
// deadline covers every transaction. Under EmissionMaxAge it covers exactly
// the transactions that are stale in pending when a boundary starts: each must
// have left pending by that boundary, into an emitted block or the block left
// open (a transaction in the current block does not age). maxage-all runs
// under two block shapes: "wide" sizes the block to outlive L source batches so
// the open block itself reaches max age (each wide configuration asserts it saw
// stale boundaries); "tight" sizes the block to fill in about L/2 batches so
// blocks seal naturally and no-fit deferrals put transactions in pending across
// boundaries. maxage runs tight only, since it never ages the open block and
// the wide guard would be vacuous. The per-policy guards after the
// loop keep the pending paths from being vacuous too.
//
// Every tx also reads and writes a per-sender key, as a real tx does through its
// nonce and balance, so the schedule-emitting policies see the intra-sender
// dependency and keep nonce order in the emitted (commit) order. Every third tx
// is 63k gas, so no-fit deferrals happen and the PendingGasDesc pass retries in a
// different order than FIFO. cw_fill21k is included because it defers rather than
// seals on a no-fit candidate.
func TestTxnBatchBuilderMaxAgeInvariantEndToEnd(t *testing.T) {
	orders := []struct {
		name  string
		order PendingOrder
	}{{"fifo", PendingFIFO}, {"gasdesc", PendingGasDesc}}
	configs := []struct {
		name string
		mode EmissionMode
		wide bool
	}{
		{"maxage-all/wide", EmissionMaxAgeAll, true},
		{"maxage-all/tight", EmissionMaxAgeAll, false},
		{"maxage/tight", EmissionMaxAge, false},
	}

	// Subtests run sequentially (no t.Parallel), so these shared maps are safe.
	pendingSeen := make(map[string]bool)      // policy -> pending was non-empty at some tight boundary
	stalePendingSeen := make(map[string]bool) // policy/mode -> a stale pending entry was present at some boundary
	for _, pname := range []string{"sequential_fill", "cw_baseline", "cw_fill21k"} {
		for _, L := range []uint{2, 5, 15} {
			for _, po := range orders {
				for _, cfg := range configs {
					t.Run(fmt.Sprintf("%s/L=%d/%s/%s", pname, L, po.name, cfg.name), func(t *testing.T) {
						pending, stalePending := runMaxAgeInvariantStream(t, pname, L, po.order, cfg.mode, cfg.wide)
						if pending && !cfg.wide {
							pendingSeen[pname] = true
						}
						if stalePending {
							stalePendingSeen[pname+"/"+cfg.mode.String()] = true
						}
					})
				}
			}
		}
	}
	// sequential_fill seals on non-fit and replays the deferred tx at once, so it
	// never carries pending across a boundary by construction; every other policy
	// must have.
	for _, pname := range []string{"cw_baseline", "cw_fill21k"} {
		if !pendingSeen[pname] {
			t.Fatalf("%s: pending was never non-empty at a boundary in any tight configuration", pname)
		}
	}
	// Every deferring policy must also have kept a deferred transaction long enough
	// for it to be stale at a boundary under each max-age mode, which is what
	// exercises the stale-pending replay end to end.
	for _, pname := range []string{"cw_baseline", "cw_fill21k"} {
		for _, mode := range []EmissionMode{EmissionMaxAgeAll, EmissionMaxAge} {
			if !stalePendingSeen[pname+"/"+mode.String()] {
				t.Fatalf("%s: no stale pending entry was ever present at a boundary under %v", pname, mode)
			}
		}
	}
}

// Stream shape shared by every TestTxnBatchBuilderMaxAgeInvariantEndToEnd
// configuration.
const (
	maxAgeStreamBatches     = 40
	maxAgeStreamTxsPerBatch = 4
	maxAgeStreamSenders     = 10
	// 3 keys with reads on (seq*2)%3: every tx reads a key another residue class
	// writes, so RAW conflicts are dense.
	maxAgeStreamKeys = 3
	maxAgeStreamTxs  = maxAgeStreamBatches * maxAgeStreamTxsPerBatch
	// (21k + 21k + 63k) / 3: every third tx is 63k gas, the rest 21k.
	maxAgeStreamAvgGas = 35_000
)

// runMaxAgeInvariantStream runs one configuration and reports whether pending
// was non-empty at some boundary, and whether a stale pending entry was present
// at some boundary.
func runMaxAgeInvariantStream(t *testing.T, pname string, L uint, order PendingOrder, mode EmissionMode, wide bool) (pending, stalePending bool) {
	const workers = 2
	blockBatches := uint64(L) + 1 // wide: a block outlives L batches
	if !wide {
		blockBatches = max(1, uint64(L)/2) // tight: blocks fill naturally before max age
	}
	// Every policy's block capacity is GasLimit * workers (per-worker queues for
	// cross-worker, GasLimit()*NumWorkers for the single-lane policies).
	gasLimit := maxAgeStreamAvgGas * maxAgeStreamTxsPerBatch * blockBatches / workers
	constraints, err := NormalizeConstraints(Constraints{Workers: workers, GasLimit: gasLimit, LookaheadBatches: L})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	policy, err := NewPolicyByName(pname, constraints)
	if err != nil {
		t.Fatalf("policy: %v", err)
	}
	assembler := &fakeAssembler{
		senderBySeq:   make(map[uint64]common.Address),
		metadataBySeq: make(map[uint64]TxMetadata),
	}
	txs := make([]*types.Transaction, maxAgeStreamTxs)
	for seq := uint64(0); seq < maxAgeStreamTxs; seq++ {
		var sender common.Address
		binary.BigEndian.PutUint64(sender[:8], seq%maxAgeStreamSenders+1)
		assembler.senderBySeq[seq] = sender
		senderKey := fmt.Sprintf("s%d", seq%maxAgeStreamSenders)
		assembler.metadataBySeq[seq] = TxMetadata{
			WriteSet: AccessSet{fmt.Sprintf("k%d", seq%maxAgeStreamKeys): {}, senderKey: {}},
			ReadSet:  AccessSet{fmt.Sprintf("k%d", (seq*2)%maxAgeStreamKeys): {}, senderKey: {}},
		}
		gas := uint64(21_000)
		if seq%3 == 0 {
			gas = 63_000
		}
		txs[seq] = types.NewTransaction(seq, common.HexToAddress("0x1"), nil, gas, nil, nil)
	}
	builder := newTestTxnBatchBuilder(policy, assembler, L)
	builder.SetPendingOrder(order)
	if err := builder.SetEmissionMode(mode); err != nil {
		t.Fatalf("set mode: %v", err)
	}
	scope := scopePending
	if mode == EmissionMaxAgeAll {
		scope = scopeAll
	}

	var (
		lastBoundary        uint64
		haveBoundary        bool
		emittedCount        = make(map[uint64]int)
		staleBoundaries     int // boundaries entered with something stale (a real flush)
		boundaryEmitted     int // blocks returned by EndTxnBatch (not Finish), forced or natural
		pendingAtBound      int // boundaries entered with a non-empty pending queue
		stalePendingAtBound int // boundaries entered with a stale pending entry
	)
	check := func(out []*EmittedBlock, atBoundary bool) {
		for _, eb := range out {
			for _, pt := range eb.Packed.Txs {
				seq := pt.Candidate.Sequence
				emittedCount[seq]++
				if scope == scopeAll && haveBoundary && pt.Candidate.BatchID+uint64(L) <= lastBoundary+1 {
					t.Fatalf("tx %d from batch %d emitted after its deadline (last boundary %d)",
						seq, pt.Candidate.BatchID, lastBoundary)
				}
			}
			if v := senderNonceViolations(eb.Packed); v != 0 {
				t.Fatalf("%d per-sender order violations in an emitted block", v)
			}
			if atBoundary {
				boundaryEmitted++
			}
		}
	}

	seq := uint64(0)
	for batch := uint64(1); batch <= maxAgeStreamBatches; batch++ {
		for range maxAgeStreamTxsPerBatch {
			out, err := builder.ProcessTx(txs[seq], batch, int(seq))
			if err != nil {
				t.Fatalf("process tx %d: %v", seq, err)
			}
			check(out, false)
			seq++
		}
		if builder.pending.len() > 0 {
			pendingAtBound++
		}
		haveCutoff := batch+1 >= uint64(L)
		cutoff := batch + 1 - uint64(L) // meaningful only when haveCutoff
		var stalePendingSeqs []uint64   // stale in pending as this boundary starts
		if haveCutoff {
			if builder.hasStale(cutoff, scope) {
				staleBoundaries++
			}
			if builder.pending.oldestBatch() <= cutoff {
				stalePendingAtBound++
			}
			// A blocked waiter is never older than its ready head (see the age
			// invariant on pendingQueue), so only stale heads need their chain scanned.
			for _, e := range builder.pending.ready {
				if e.batchID > cutoff {
					continue
				}
				stalePendingSeqs = append(stalePendingSeqs, e.sequence)
				for _, w := range builder.pending.blocked[e.sender] {
					if w.batchID <= cutoff {
						stalePendingSeqs = append(stalePendingSeqs, w.sequence)
					}
				}
			}
		}
		out, err := builder.EndTxnBatch(batch)
		if err != nil {
			t.Fatalf("end batch %d: %v", batch, err)
		}
		check(out, true)
		// Both scopes: a stale pending tx is placed by the boundary that finds it,
		// into an emitted block or the block left open (nonce == seq in this
		// stream). The survival check and the exactly-once check below would
		// also catch a lost tx; this loop localises it to the boundary.
		open := nonces(assembler.current)
		for _, staleSeq := range stalePendingSeqs {
			if emittedCount[staleSeq] != 1 && !slices.Contains(open, staleSeq) {
				t.Fatalf("stale pending tx %d (cutoff %d) not placed by boundary %d", staleSeq, cutoff, batch)
			}
		}
		if haveCutoff && builder.pending.oldestBatch() <= cutoff {
			t.Fatalf("a pending tx from batch <= %d survived boundary %d", cutoff, batch)
		}
		lastBoundary, haveBoundary = batch, true
	}
	out, err := builder.Finish()
	if err != nil {
		t.Fatalf("finish: %v", err)
	}
	check(out, false)

	for s := uint64(0); s < maxAgeStreamTxs; s++ {
		if emittedCount[s] != 1 {
			t.Fatalf("tx %d emitted %d times, want exactly once", s, emittedCount[s])
		}
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("%d transactions left pending after Finish", got)
	}
	t.Logf("staleBoundaries=%d boundaryEmitted=%d pendingAtBoundary=%d stalePendingAtBoundary=%d",
		staleBoundaries, boundaryEmitted, pendingAtBound, stalePendingAtBound)
	// Vacuity guard for the wide shape: the open block must have reached max age
	// and the boundary must have emitted something for it (with whole-queue
	// replay the flush may resolve through natural emissions alone).
	if wide && (staleBoundaries == 0 || boundaryEmitted == 0) {
		t.Fatalf("no stale boundary / boundary emission ever occurred (%d / %d); the invariant held vacuously",
			staleBoundaries, boundaryEmitted)
	}
	return pendingAtBound > 0, stalePendingAtBound > 0
}

func nonces(txs types.Transactions) []uint64 {
	out := make([]uint64, txs.Len())
	for i := 0; i < txs.Len(); i++ {
		out[i] = txs[i].Nonce()
	}
	return out
}
