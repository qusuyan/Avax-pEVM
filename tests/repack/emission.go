package repack

// emissionStrategy decides what a TxnBatchBuilder does as transactions flow and at
// batch boundaries. It encapsulates the only behavior that differs between the
// offline-rebuild path (lookaheadEmission: lookahead-driven, no drop) and the
// microbench path (perBatchEmission: one block per batch + TTL drop). Strategies
// live in this package and drive the builder through its unexported helpers;
// callers select one via the builder constructor.
type emissionStrategy interface {
	// deferToPending reports that the per-slot service cap is reached for the
	// current window: ProcessTx should bypass the policy and enqueue the candidate
	// straight to pending. Always false for lookahead emission.
	deferToPending() bool
	// notePolicyEmit observes a policy-driven block emission during the current
	// window, letting a capping strategy close the window. No-op for lookahead.
	notePolicyEmit()
	// endBatch handles a batch boundary (the discrete clock tick). batchID is the
	// source/window identifier supplied by the caller; lookahead emission ignores
	// it.
	endBatch(b *TxnBatchBuilder, batchID uint64) ([]*EmittedBlock, error)
	// finish handles end-of-stream finalization.
	finish(b *TxnBatchBuilder) ([]*EmittedBlock, error)
}

// lookaheadEmission reproduces the original EndTxnBatch/Finish semantics: a batch
// boundary force-drains the current packing window only once every `lookahead`
// batches, and never drops a transaction. It owns the lookahead bookkeeping that
// previously lived on TxnBatchBuilder. It imposes no service cap, so ProcessTx
// behaves exactly as before.
type lookaheadEmission struct {
	lookahead uint
	seen      uint
}

// newLookaheadEmission normalizes lookahead to at least 1, so endBatch can rely on
// the invariant without re-checking.
func newLookaheadEmission(lookahead uint) *lookaheadEmission {
	if lookahead == 0 {
		lookahead = 1
	}
	return &lookaheadEmission{lookahead: lookahead}
}

func (l *lookaheadEmission) deferToPending() bool { return false }

func (l *lookaheadEmission) notePolicyEmit() {}

func (l *lookaheadEmission) endBatch(b *TxnBatchBuilder, _ uint64) ([]*EmittedBlock, error) {
	l.seen++
	if l.seen%l.lookahead != 0 {
		return nil, nil
	}
	return b.drainCurrentAndPending(false)
}

func (l *lookaheadEmission) finish(b *TxnBatchBuilder) ([]*EmittedBlock, error) {
	return b.drainCurrentAndPending(true)
}

// perBatchEmission models a fixed-rate block producer fed by a bounded mempool: it
// force-emits exactly one block per batch (the discrete time window) and evicts
// transactions that have waited in pending for more than ttl batches. It is the
// microbench's steady-state / TTL-drop feeding strategy (see
// doc/batch_clock_ttl_microbench_design.md); the offline rebuild does not use it.
type perBatchEmission struct {
	// ttl is the maximum number of batches a transaction may wait in pending
	// before eviction: a transaction that arrived in batch b is dropped at the
	// boundary of batch b+ttl.
	ttl uint64
	// windowEmitted records that this window's single block has already been
	// emitted (by a mid-window policy fill), so further arrivals defer to pending
	// until the next boundary opens a new window. Reset each boundary.
	windowEmitted bool
}

func newPerBatchEmission(ttl uint64) *perBatchEmission {
	return &perBatchEmission{ttl: ttl}
}

func (p *perBatchEmission) deferToPending() bool { return p.windowEmitted }

func (p *perBatchEmission) notePolicyEmit() { p.windowEmitted = true }

func (p *perBatchEmission) endBatch(b *TxnBatchBuilder, batchID uint64) ([]*EmittedBlock, error) {
	var out []*EmittedBlock
	// 1) Emit this window's block, unless the policy already emitted it mid-window.
	if !p.windowEmitted {
		// PendingBeforeEmitFiller policies first top off the open block from
		// pending (through RetryPushCandidate) so it is not sealed under-filled.
		// stopAfterEmit caps the fill at the window's single block: if the fill
		// overflows and emits, that block is this window's emission and the
		// overflow stays pending for the next window.
		if _, ok := b.policy.(PendingBeforeEmitFiller); ok {
			prefill, _, err := b.replayPending(true, true)
			if err != nil {
				return nil, err
			}
			out = append(out, prefill...)
			if len(prefill) > 0 {
				p.windowEmitted = true
			}
		}
	}
	if !p.windowEmitted {
		emitted, err := b.forceEmitCurrentBlock()
		if err != nil {
			return nil, err
		}
		if emitted != nil {
			out = append(out, emitted)
		}
	}
	// 2) Evict the conflict tail: drop pending transactions that arrived ttl or
	// more batches ago. The guard avoids unsigned underflow for the first ttl
	// batches (nothing is old enough to expire yet).
	if batchID >= p.ttl {
		b.pending.dropOlderThan(batchID-p.ttl, b.onDrop)
	}
	// 3) Open the next window and give surviving pending transactions first dibs on
	// the fresh block. retry=false: this is a fresh block that will keep receiving
	// stream transactions, so first-pass admission applies (a filler policy
	// re-defers RAW-clean candidates here). If replay fills and emits a block, that
	// consumes the next window's single slot, so windowEmitted is set again.
	p.windowEmitted = false
	replayEmitted, _, err := b.replayPending(true, false)
	if err != nil {
		return nil, err
	}
	if len(replayEmitted) > 0 {
		p.windowEmitted = true
	}
	out = append(out, replayEmitted...)
	return out, nil
}

// finish flushes any remaining work for finite-input callers. The microbench
// stops mid-stream and never calls it; finish is defined for completeness and
// parity with lookahead emission.
func (p *perBatchEmission) finish(b *TxnBatchBuilder) ([]*EmittedBlock, error) {
	return b.drainCurrentAndPending(true)
}
