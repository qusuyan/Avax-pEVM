package repack

import (
	"fmt"
	"math"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/log"
)

// Filler is one filler transaction as a FillerSource hands it to the builder:
// a signed transaction standing in for a mempool transaction that never reached
// the production chain, plus its recovered sender (the builder checks it
// against the observed sender whenever it observes the filler).
//
// The builder assigns the filler a Candidate.Sequence on its first offer and
// carries it in unexported fields. A source must hand back to Next exactly the
// value it received from Declined, so a filler keeps its sequence across
// offers if the source offers it again, as a deferred stream transaction does.
type Filler struct {
	Tx     *types.Transaction
	Sender common.Address

	sequence    uint64
	hasSequence bool
}

// FillerSource supplies filler transactions that top off a block the builder is
// about to force-emit (see TxnBatchBuilder.SetFillerSource and
// doc/done/filler_injection_design.md). What the fillers are and how they are
// ordered is the source's business; the builder only pulls and reports.
//
// Inside one fill the builder calls Next repeatedly, offering each filler to
// the open block, until Next reports nothing more or the policy seals the
// block. A filler handed out by Next is outstanding until exactly one of
// Placed or Declined returns it:
//
//   - Placed: the policy committed it into the block. It is consumed.
//   - Declined: the policy did not place it in this block (it declined it, or
//     sealed the block on it), or the builder never offered it because its
//     hash was already in the block. It is returned to the source, which
//     decides whether to offer it to a later block or drop it. The builder
//     reports declines only after the fill, so a declined filler is not
//     re-offered to the same block.
//
// Whether a filler fits is the policy's call alone, exactly as for a stream
// transaction: the builder applies no gas rule of its own, so a filler the
// policy admits by widening the block widens it, and a filler the policy can
// never place comes back Declined at every forced block. Keeping such fillers
// out is the source's job.
//
// Per-sender order is the source's responsibility, and only matters to a
// source whose fillers need nonce validity: such a source must not hand out a
// sender's later filler while an earlier one from that sender is outstanding or
// still unplaced, so that the sender's fillers are committed in nonce order. A
// source whose fillers execute only under the repack account-check bypass and
// whose nonces are already spent (replicas of on-chain transactions) may ignore
// this; the builder enforces nothing here.
//
// The builder enforces the outstanding rule for the fill it is running: a
// filler handed out twice in one fill fails the run. Fillers are told apart by
// transaction identity (the *types.Transaction pointer), so a source must give
// every filler its own object; replicas of one on-chain transaction are fine
// as long as each is a separate decode or copy. A source is never asked about
// fillers outside a fill, and its fillers never enter the pending queue, the
// capture, the tx log, or any aging rule.
type FillerSource interface {
	Next() (Filler, bool)
	Placed(Filler)
	Declined(Filler)
}

// fillerBatchID is the Candidate.BatchID of every filler: a filler has no
// source batch. It is the pending queue's own "empty" sentinel, so a filler can
// never lower currentBlockOldestBatch or read as stale, and it is never written
// anywhere a real batch is expected (fillers are neither captured nor
// tx-logged).
const fillerBatchID = math.MaxUint64

// fillStats counts one fill's offers and outcomes.
type fillStats struct {
	offers   int // fillers observed and pushed to the policy
	placed   int // included in the block
	declined int // declined by the policy
	skipped  int // not offered to this block: its hash is already in it
	sealed   bool
}

// SetFillerSource attaches a filler source; nil (the default) disables filling.
// Fillers are offered to every non-empty block the builder is about to
// force-emit; see fillFromSource.
func (b *TxnBatchBuilder) SetFillerSource(source FillerSource) {
	b.fillers = source
}

// fillFromSource offers the filler source to the open block, which the caller
// is about to force-emit. It stops when the policy seals the block (the block
// is full; that block is returned) or when the source has nothing more to
// offer (nil is returned and the caller force-emits). Placed fillers are
// consumed; declined and skipped ones go back to the source after the fill, so
// each is offered at most once per block (within a block, floors only rise and
// free space only shrinks, so a second offer would not be admitted, bar two rare
// cases knowingly forgone: a GapDeferFrac decline, and a validation no-fit
// whose execution slot another filler then takes).
//
// It never runs on an empty block, so there are no filler-only blocks, and it
// never touches the fresh block a seal opens: that block fills from pending and
// the stream, and meets fillers only when it is force-emitted in turn. It adds
// no pending replay: real transactions were already offered to this block, when
// they arrived or when the block opened.
//
// A filler goes through the path a deferred transaction does: observe
// (speculative execution against the current state), then push. It carries the
// fillerBatchID sentinel as its batch and is marked as a filler
// (Candidate.IsFiller) so the summary can separate it. PendingBeforeEmitFiller
// policies are offered fillers
// through RetryPushCandidate only, skipping the first-pass phase the pending
// top-off runs: very_bad's first-pass rule prefers conflicting candidates and
// would decline the low-conflict fillers.
func (b *TxnBatchBuilder) fillFromSource() (*EmittedBlock, error) {
	if b.fillers == nil || b.currentBlockOldestBatch == math.MaxUint64 {
		return nil, nil
	}
	b.fill = fillStats{}
	// Read before the fill: a seal during it opens the next block.
	height := b.builder.CurrentBlockHeight()
	_, retry := b.policy.(PendingBeforeEmitFiller)
	var sealed *EmittedBlock
	var leftover []Filler
	// offered enforces the source contract that a filler handed out by Next is
	// not handed out again until it has been returned, which for declined
	// fillers is after this fill: it is what keeps every filler to one offer
	// per block. Keyed by transaction identity rather than sequence, so a source
	// that re-hands a rebuilt, unstamped value is caught too (it would otherwise
	// be stamped afresh and loop forever); two distinct fillers with one hash are
	// distinct transactions and are both allowed.
	offered := make(map[*types.Transaction]struct{})
	for sealed == nil {
		filler, ok := b.fillers.Next()
		if !ok {
			break
		}
		if _, again := offered[filler.Tx]; again {
			return nil, fmt.Errorf("filler source handed out filler %s twice in one fill", filler.Tx.Hash())
		}
		offered[filler.Tx] = struct{}{}
		if !filler.hasSequence {
			filler.sequence = b.nextSequence
			filler.hasSequence = true
			b.nextSequence++
		}
		if b.skipFiller(filler) {
			b.fill.skipped++
			leftover = append(leftover, filler)
			continue
		}
		candidate, err := b.observeFiller(filler)
		if err != nil {
			return nil, err
		}
		b.fill.offers++
		emitted, included, err := b.pushCandidate(candidate, retry)
		if err != nil {
			return nil, err
		}
		if included {
			b.fill.placed++
			b.fillers.Placed(filler)
			continue
		}
		leftover = append(leftover, filler)
		if emitted != nil {
			sealed = emitted
		} else {
			b.fill.declined++
		}
	}
	for _, filler := range leftover {
		b.fillers.Declined(filler)
	}
	b.fill.sealed = sealed != nil
	log.Debug("Filled block from filler source",
		"height", height, "offers", b.fill.offers, "placed", b.fill.placed,
		"declined", b.fill.declined, "skipped", b.fill.skipped, "sealed", b.fill.sealed)
	if sealed == nil {
		return nil, nil
	}
	// pushCandidate records a policy emission as natural, but this seal was
	// initiated by the builder: keep forced_block_count measuring how often the
	// boundary binds. Whether the block ended up full shows in its utilization.
	sealed.Forced = true
	return sealed, nil
}

// observeFiller speculatively executes a filler under the fillerBatchID
// sentinel (a filler has no source batch) and marks the candidate as a filler.
// The sender the source gave is checked on every observation, since a Filler
// carries no "observed before" state; a mismatch is a defect in the source and
// fails the run, as an observation error does.
func (b *TxnBatchBuilder) observeFiller(filler Filler) (Candidate, error) {
	candidate, err := b.observeCandidate(pendingEntry{
		tx:       filler.Tx,
		batchID:  fillerBatchID,
		sequence: filler.sequence,
		sender:   filler.Sender,
	}, false)
	if err != nil {
		return Candidate{}, err
	}
	candidate.filler = true
	if candidate.Sender != filler.Sender {
		return Candidate{}, fmt.Errorf("filler %s: sender given by the filler source %s differs from observed sender %s", filler.Tx.Hash(), filler.Sender, candidate.Sender)
	}
	return candidate, nil
}

// skipFiller reports that a filler must not be offered to the open block: its
// hash is already in the block. A replica of an on-chain transaction is the
// same signed bytes as its original, and the serial re-executor keys logs by
// transaction hash, so a second occurrence in one block would collect both
// transactions' logs into its receipt. Only a filler can arrive second:
// nothing is pushed into a block after its fill. The filler goes back to the
// source, unobserved, after the fill.
func (b *TxnBatchBuilder) skipFiller(filler Filler) bool {
	_, dup := b.openBlockHashes[filler.Tx.Hash()]
	return dup
}
