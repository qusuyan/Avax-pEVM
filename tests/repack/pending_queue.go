package repack

import (
	"math"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
)

// pendingEntry is one deferred candidate awaiting retry against a future block.
type pendingEntry struct {
	tx       *types.Transaction
	batchID  uint64
	sequence uint64
	sender   common.Address
	// sourceIndex and arrivalHeight are the Candidate.SourceIndex /
	// Candidate.ArrivalHeight recorded by ProcessTx, carried here so a
	// re-observed candidate keeps them (see TxnBatchBuilder.observeCandidate).
	sourceIndex   int
	arrivalHeight uint64
}

// PendingOrder selects the order the pending queue hands ready candidates back
// for retry.
type PendingOrder int

const (
	// PendingFIFO retries in source (sequence) order.
	PendingFIFO PendingOrder = iota
	// PendingGasDesc retries largest gas-reservation first (first-fit-
	// decreasing). Per-sender (nonce) order is preserved regardless of this
	// setting (see pendingQueue), so the priority only reorders transactions
	// from different senders.
	PendingGasDesc
)

// pendingQueue owns every deferred candidate and the rule that a sender's
// transactions are retried in source (nonce) order. It keeps at most one
// transaction per sender eligible at a time:
//
//   - ready holds those eligible-now transactions (one per sender), handed out
//     by dequeue in PendingOrder priority.
//   - blocked maps a sender to its later transactions, queued FIFO behind the
//     ready one. A sender's presence as a key means it has an outstanding
//     transaction; a later transaction from it must wait.
//
// When a sender's ready transaction is placed (placed), its next blocked
// transaction is promoted into ready. A later same-sender transaction is
// therefore never handed out ahead of an earlier one — the ordering is
// structural — and blocked transactions are never re-observed while they wait.
//
// Age invariant: a sender's ready entry is always its oldest. Transactions are
// enqueued in source order, which is nonce order, which is nondecreasing arrival
// (batch) order per sender; placed promotes the next blocked sibling, restore
// puts the same head back, and dropOlderThan removes whole chains. So the ready
// head is its chain's lowest nonce and lowest batch, and scanning ready alone
// answers every age question (oldestBatch, dropOlderThan) exactly.
//
// The deferred set is small (deferrals are rare), so the linear scans here are
// cheap and keep the structure trivial.
type pendingQueue struct {
	order   PendingOrder
	ready   []pendingEntry
	blocked map[common.Address][]pendingEntry
}

func newPendingQueue(order PendingOrder) *pendingQueue {
	return &pendingQueue{order: order, blocked: make(map[common.Address][]pendingEntry)}
}

// hasSender reports whether the queue already holds a transaction from sender.
// A newly deferred transaction from such a sender must wait behind the earlier
// one rather than being tried now.
func (q *pendingQueue) hasSender(sender common.Address) bool {
	_, ok := q.blocked[sender]
	return ok
}

// enqueue defers a newly observed candidate, preserving per-sender order: it
// becomes the sender's ready transaction if the sender has none outstanding,
// otherwise it waits in that sender's blocked queue behind the earlier ones.
func (q *pendingQueue) enqueue(entry pendingEntry) {
	if waiting, ok := q.blocked[entry.sender]; ok {
		q.blocked[entry.sender] = append(waiting, entry)
		return
	}
	q.blocked[entry.sender] = nil // mark the sender outstanding (no waiting txns yet)
	q.ready = append(q.ready, entry)
}

// dequeue removes and returns the best-priority ready transaction, or ok=false
// if none are ready. The caller must follow up with exactly one of placed (the
// transaction was committed) or restore (it did not fit and should be retried),
// so the per-sender ordering state stays consistent.
func (q *pendingQueue) dequeue() (pendingEntry, bool) {
	if len(q.ready) == 0 {
		return pendingEntry{}, false
	}
	best := 0
	for i := 1; i < len(q.ready); i++ {
		if q.preferred(q.ready[i], q.ready[best]) {
			best = i
		}
	}
	e := q.ready[best]
	q.ready = append(q.ready[:best], q.ready[best+1:]...)
	return e, true
}

// oldestBatch returns the smallest arrival batch among all deferred
// transactions, or math.MaxUint64 when the queue is empty. Scanning ready is
// exact by the age invariant on pendingQueue. It must not be called while a
// dequeued entry is outstanding (between dequeue and placed/restore), since that
// entry is not in ready and would be missed.
func (q *pendingQueue) oldestBatch() uint64 {
	oldest := uint64(math.MaxUint64)
	for _, e := range q.ready {
		oldest = min(oldest, e.batchID)
	}
	return oldest
}

// placed reports that the transaction dequeue last returned for this sender was
// placed into a block; the sender's next blocked transaction (if any) becomes
// ready, otherwise the sender is dropped.
func (q *pendingQueue) placed(sender common.Address) {
	waiting := q.blocked[sender]
	if len(waiting) > 0 {
		q.ready = append(q.ready, waiting[0])
		q.blocked[sender] = waiting[1:]
		return
	}
	delete(q.blocked, sender)
}

// restore returns a dequeued transaction that could not be placed back to the
// ready set; it remains its sender's earliest outstanding transaction.
func (q *pendingQueue) restore(entry pendingEntry) {
	q.ready = append(q.ready, entry)
}

// dropOlderThan evicts every sender whose earliest (ready) pending transaction
// arrived in a batch <= cutoff, removing that sender's whole chain (its ready
// entry plus all blocked siblings). onDrop, if non-nil, is invoked once per
// evicted sender with that sender's lowest dropped nonce — equivalently, its next
// valid nonce, the point a generator should regenerate from. The higher nonces in
// the chain are dropped too, which the receiver infers from suffix semantics. It
// returns the total number of transactions dropped.
//
// Testing only the ready (earliest) entry is exact by the age invariant on
// pendingQueue: if it is new enough to keep, every blocked sibling is too; if it
// is old enough to drop, the whole chain is dead anyway (a dropped nonce strands
// its successors, which can never execute). The ready entry is also the chain's
// lowest nonce, so its tx nonce is the sender's next valid nonce after the drop.
func (q *pendingQueue) dropOlderThan(cutoff uint64, onDrop func(common.Address, uint64)) int {
	dropped := 0
	kept := q.ready[:0]
	for _, e := range q.ready {
		if e.batchID <= cutoff {
			dropped += 1 + len(q.blocked[e.sender])
			delete(q.blocked, e.sender)
			if onDrop != nil {
				onDrop(e.sender, e.tx.Nonce())
			}
			continue
		}
		kept = append(kept, e)
	}
	q.ready = kept
	return dropped
}

// len is the total number of deferred transactions (ready plus blocked).
func (q *pendingQueue) len() int {
	n := len(q.ready)
	for _, waiting := range q.blocked {
		n += len(waiting)
	}
	return n
}

// preferred reports whether a should be dequeued before b.
func (q *pendingQueue) preferred(a, b pendingEntry) bool {
	if q.order == PendingGasDesc {
		ag, bg := a.tx.Gas(), b.tx.Gas()
		if ag != bg {
			return ag > bg
		}
	}
	return a.sequence < b.sequence
}
