package repack

import "fmt"

// EmissionMode selects how a TxnBatchBuilder's batch boundaries emit blocks on
// the rebuild path. Every mode reads its window from the builder's
// lookaheadBatches (Constraints.LookaheadBatches, the -lookahead-batches flag).
type EmissionMode int

const (
	// EmissionMaxAge (the zero value, and the default of pack's -emission
	// flag; repack.sh passes lookahead) places, at each boundary, the deferred
	// (pending) transactions that have waited lookaheadBatches source blocks:
	// the pending queue is replayed into the current block, younger entries
	// included, and the current block is force-sealed only if it declined a
	// stale entry (a no-fit the policy seals on is a natural emission). The
	// current block's own transactions never trigger a seal, so a block may
	// span more than lookaheadBatches source blocks. See maxAgeEmission.
	EmissionMaxAge EmissionMode = iota
	// EmissionMaxAgeAll is EmissionMaxAge with the open block's transactions
	// aging too, so a transaction from batch B is always sealed before any
	// transaction from batch B + lookaheadBatches is offered to the policy.
	EmissionMaxAgeAll
	// EmissionLookahead is the original barrier: every lookaheadBatches-th
	// boundary force-drains the open block and the whole pending queue,
	// regardless of how old anything is. See lookaheadEmission.
	EmissionLookahead
)

// ParseEmissionMode maps the -emission flag values "maxage", "maxage-all" and
// "lookahead" to their modes.
func ParseEmissionMode(s string) (EmissionMode, error) {
	switch s {
	case "maxage":
		return EmissionMaxAge, nil
	case "maxage-all":
		return EmissionMaxAgeAll, nil
	case "lookahead":
		return EmissionLookahead, nil
	default:
		return EmissionMaxAge, fmt.Errorf("unknown emission mode %q (want maxage, maxage-all or lookahead)", s)
	}
}

func (m EmissionMode) String() string {
	switch m {
	case EmissionMaxAge:
		return "maxage"
	case EmissionMaxAgeAll:
		return "maxage-all"
	case EmissionLookahead:
		return "lookahead"
	default:
		return fmt.Sprintf("EmissionMode(%d)", int(m))
	}
}

// maxAgeScope selects which un-emitted transactions the max-age rule applies
// to: pending only (EmissionMaxAge) or pending and the open block
// (EmissionMaxAgeAll).
type maxAgeScope int

const (
	scopePending maxAgeScope = iota
	scopeAll
)

// emissionStrategy decides what a TxnBatchBuilder does as transactions flow and at
// batch boundaries. It encapsulates the only behavior that differs between the
// offline-rebuild strategies (maxAgeEmission: age-bounded force-emit, no drop;
// lookaheadEmission: the original periodic barrier, no drop) and the microbench
// path (perBatchEmission: one block per batch + TTL drop). Strategies live in
// this package and drive the builder through its unexported helpers; callers
// select one via the builder constructor and its Set*Emission methods.
type emissionStrategy interface {
	// windowClosed reports that the per-slot service cap is reached for the
	// current window: ProcessTx must not offer further candidates to the policy
	// (they go straight to pending) until the next boundary opens a new window.
	// This is unrelated to a candidate the policy declines, which goes to pending
	// on every strategy. Always false for the rebuild-path strategies.
	windowClosed() bool
	// notePolicyEmit observes a policy-driven block emission during the current
	// window, letting a capping strategy close the window. No-op for the
	// rebuild-path strategies.
	notePolicyEmit()
	// endBatch handles a batch boundary (the discrete clock tick). batchID is the
	// ID of the batch just fed; see TxnBatchBuilder.EndTxnBatch for the caller
	// contract. lookaheadEmission counts boundaries and ignores the value.
	endBatch(b *TxnBatchBuilder, batchID uint64) ([]*EmittedBlock, error)
	// finish handles end-of-stream finalization.
	finish(b *TxnBatchBuilder) ([]*EmittedBlock, error)
}

// maxAgeEmission bounds how long a deferred transaction may wait in pending:
// at the boundary of source batch H every pending transaction whose origin
// batch is <= H + 1 - maxAge is placed into a block (younger pending entries
// are replayed alongside). With scopePending (EmissionMaxAge, the default) that
// is all: a stale one is pulled into the current block, which is force-sealed
// only if it declined the stale one (a no-fit the policy seals on is a natural
// emission), and otherwise stays open. With scopeAll
// (EmissionMaxAgeAll) the current block's transactions are in scope too and the
// block is force-sealed once it holds one that old, so a transaction from batch
// B is always sealed before any transaction from batch B + maxAge is offered to
// the policy. A boundary at which nothing in scope is that old does no work at
// all. It never drops a transaction and imposes no service cap, so ProcessTx is
// unchanged.
//
// maxAge is Constraints.LookaheadBatches; the flag name predates per-transaction
// aging.
type maxAgeEmission struct {
	maxAge uint64
	scope  maxAgeScope
}

// newMaxAgeEmission normalizes maxAge to at least 1 (every pending transaction
// is placed, and under scopeAll sealed, at every boundary), matching
// NormalizeConstraints.
func newMaxAgeEmission(maxAge uint, scope maxAgeScope) *maxAgeEmission {
	if maxAge == 0 {
		maxAge = 1
	}
	return &maxAgeEmission{maxAge: uint64(maxAge), scope: scope}
}

func (m *maxAgeEmission) windowClosed() bool { return false }

func (m *maxAgeEmission) notePolicyEmit() {}

func (m *maxAgeEmission) endBatch(b *TxnBatchBuilder, batchID uint64) ([]*EmittedBlock, error) {
	if batchID+1 < m.maxAge {
		return nil, nil // nothing can be old enough yet; guards the unsigned underflow of cutoff
	}
	cutoff := batchID + 1 - m.maxAge
	if !b.hasStale(cutoff, m.scope) {
		return nil, nil // fast path: no policy call, no replay
	}
	return b.flushOlderThan(cutoff, m.scope)
}

func (m *maxAgeEmission) finish(b *TxnBatchBuilder) ([]*EmittedBlock, error) {
	return b.drainCurrentAndPending()
}

// lookaheadEmission is the original rebuild-path barrier, kept selectable for
// comparison (EmissionLookahead): every lookahead-th boundary force-drains the
// open block and replays the whole pending queue, regardless of age, and never
// drops a transaction. The final under-filled block of the drain is left open
// for the next batch. Between barriers a boundary does nothing, so a
// transaction's wait is a sawtooth of up to lookahead batches rather than a
// bound. It imposes no service cap, so ProcessTx is unchanged.
type lookaheadEmission struct {
	lookahead uint
	seen      uint
}

// newLookaheadEmission normalizes lookahead to at least 1, so the modulo in
// endBatch is well defined.
func newLookaheadEmission(lookahead uint) *lookaheadEmission {
	if lookahead == 0 {
		lookahead = 1
	}
	return &lookaheadEmission{lookahead: lookahead}
}

func (l *lookaheadEmission) windowClosed() bool { return false }

func (l *lookaheadEmission) notePolicyEmit() {}

func (l *lookaheadEmission) endBatch(b *TxnBatchBuilder, _ uint64) ([]*EmittedBlock, error) {
	l.seen++
	if l.seen%l.lookahead != 0 {
		return nil, nil
	}
	return b.drainLookaheadBoundary()
}

func (l *lookaheadEmission) finish(b *TxnBatchBuilder) ([]*EmittedBlock, error) {
	return b.drainCurrentAndPending()
}

// perBatchEmission models a fixed-rate block producer fed by a bounded mempool: it
// force-emits exactly one block per batch (the discrete time window) and evicts
// transactions that have waited in pending for more than ttl batches. It is the
// microbench's steady-state / TTL-drop feeding strategy; the offline rebuild does
// not use it. With a finite input and no drops, total gas and the workload's
// dependency structure are fixed, so a parallel packing only moves the
// conflict-heavy tail later in the run; evicting expired transactions lets the
// measured blocks show sustained throughput. The microbench stops after its
// target block count and never calls finish.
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

func (p *perBatchEmission) windowClosed() bool { return p.windowEmitted }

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
			prefill, _, err := b.replayPending(replayOpts{stopAfterEmit: true, retry: true})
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
	replayEmitted, _, err := b.replayPending(replayOpts{stopAfterEmit: true})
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
// parity with max-age emission.
func (p *perBatchEmission) finish(b *TxnBatchBuilder) ([]*EmittedBlock, error) {
	return b.drainCurrentAndPending()
}
