package repack

import (
	"math"
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
)

func pe(seq uint64, sender common.Address, gas uint64) pendingEntry {
	return pendingEntry{
		tx:       types.NewTransaction(seq, common.Address{}, nil, gas, nil, nil),
		sequence: seq,
		sender:   sender,
	}
}

func seqsOf(entries []pendingEntry) []uint64 {
	out := make([]uint64, len(entries))
	for i, e := range entries {
		out[i] = e.sequence
	}
	return out
}

// peb builds a pending entry stamped with an arrival batch, for batch-age tests.
func peb(seq uint64, sender common.Address, batchID uint64) pendingEntry {
	e := pe(seq, sender, 100)
	e.batchID = batchID
	return e
}

// TestPendingQueueDropOlderThanEvictsSenderSuffix verifies a sender whose earliest
// (ready) tx has expired is evicted whole — ready entry plus every blocked sibling
// — with onDrop fired exactly once for that sender.
func TestPendingQueueDropOlderThanEvictsSenderSuffix(t *testing.T) {
	s := common.HexToAddress("0x1")
	q := newPendingQueue(PendingFIFO)
	q.enqueue(peb(0, s, 0)) // ready (earliest)
	q.enqueue(peb(1, s, 0)) // blocked
	q.enqueue(peb(2, s, 0)) // blocked

	var dropped []common.Address
	var reportedNonce uint64
	n := q.dropOlderThan(0, func(a common.Address, nonce uint64) {
		dropped = append(dropped, a)
		reportedNonce = nonce
	})
	if n != 3 {
		t.Fatalf("dropped count = %d, want 3 (whole chain)", n)
	}
	if reportedNonce != 0 {
		t.Fatalf("onDrop nonce = %d, want 0 (chain's lowest = ready nonce)", reportedNonce)
	}
	if len(dropped) != 1 || dropped[0] != s {
		t.Fatalf("onDrop senders = %v, want [%v] (once per sender)", dropped, s)
	}
	if q.len() != 0 {
		t.Fatalf("len = %d after suffix drop, want 0", q.len())
	}
	if q.hasSender(s) {
		t.Fatalf("sender still tracked after suffix drop")
	}
}

// TestPendingQueueDropOlderThanKeepsNewerAndIsNilSafe checks the cutoff boundary
// (drop <= cutoff, keep newer), that the surviving sender is still dequeueable,
// and that a nil onDrop is tolerated.
func TestPendingQueueDropOlderThanKeepsNewerAndIsNilSafe(t *testing.T) {
	old := common.HexToAddress("0xa")
	recent := common.HexToAddress("0xb")
	q := newPendingQueue(PendingFIFO)
	q.enqueue(peb(0, old, 1))    // arrived batch 1
	q.enqueue(peb(1, recent, 3)) // arrived batch 3

	n := q.dropOlderThan(2, nil) // cutoff 2: drop batch<=2 (old), keep batch 3
	if n != 1 {
		t.Fatalf("dropped = %d, want 1", n)
	}
	if q.hasSender(old) {
		t.Fatalf("old sender (batch 1 <= cutoff 2) not dropped")
	}
	if !q.hasSender(recent) {
		t.Fatalf("recent sender (batch 3 > cutoff 2) wrongly dropped")
	}
	if q.len() != 1 {
		t.Fatalf("len = %d, want 1", q.len())
	}
	if e, ok := q.dequeue(); !ok || e.sequence != 1 {
		t.Fatalf("remaining dequeue = (%d,%v), want seq 1 ok", e.sequence, ok)
	}
}

// TestPendingQueueDropOlderThanNothingExpired confirms a cutoff below every
// arrival batch drops nothing.
func TestPendingQueueDropOlderThanNothingExpired(t *testing.T) {
	s := common.HexToAddress("0x5")
	q := newPendingQueue(PendingFIFO)
	q.enqueue(peb(0, s, 5))
	if n := q.dropOlderThan(4, nil); n != 0 { // cutoff 4 < arrival 5
		t.Fatalf("dropped = %d, want 0", n)
	}
	if q.len() != 1 {
		t.Fatalf("len = %d, want 1", q.len())
	}
}

// TestPendingQueueDropOlderThanMixed evicts only the expired sender's chain while
// leaving a newer sender intact, and reports the aggregate count.
func TestPendingQueueDropOlderThanMixed(t *testing.T) {
	oldS := common.HexToAddress("0x1")
	newS := common.HexToAddress("0x2")
	q := newPendingQueue(PendingFIFO)
	q.enqueue(peb(0, oldS, 0)) // ready old
	q.enqueue(peb(1, oldS, 0)) // blocked old
	q.enqueue(peb(2, newS, 5)) // ready new

	var dropped []common.Address
	n := q.dropOlderThan(0, func(a common.Address, _ uint64) { dropped = append(dropped, a) })
	if n != 2 {
		t.Fatalf("dropped = %d, want 2 (old chain only)", n)
	}
	if len(dropped) != 1 || dropped[0] != oldS {
		t.Fatalf("onDrop senders = %v, want [%v]", dropped, oldS)
	}
	if q.hasSender(oldS) {
		t.Fatalf("expired sender retained")
	}
	if !q.hasSender(newS) {
		t.Fatalf("newer sender dropped")
	}
	if q.len() != 1 {
		t.Fatalf("len = %d, want 1", q.len())
	}
}

// TestPendingQueueDropOlderThanCompactsNonLeading drops a sender sitting in the
// MIDDLE of the ready slice (surviving senders both before and after it),
// exercising the in-place compaction's index bookkeeping and pinning that the
// survivors keep their identity and relative order.
func TestPendingQueueDropOlderThanCompactsNonLeading(t *testing.T) {
	before := common.HexToAddress("0xb1")
	expired := common.HexToAddress("0xe0")
	after := common.HexToAddress("0xb2")
	q := newPendingQueue(PendingFIFO)
	q.enqueue(peb(0, before, 5))  // survives
	q.enqueue(peb(1, expired, 0)) // expired, middle of the ready slice
	q.enqueue(peb(2, after, 5))   // survives

	var dropped []common.Address
	n := q.dropOlderThan(0, func(a common.Address, _ uint64) { dropped = append(dropped, a) })
	if n != 1 {
		t.Fatalf("dropped = %d, want 1", n)
	}
	if len(dropped) != 1 || dropped[0] != expired {
		t.Fatalf("onDrop senders = %v, want [%v]", dropped, expired)
	}
	if got := seqsOf(q.ready); len(got) != 2 || got[0] != 0 || got[1] != 2 {
		t.Fatalf("ready after middle drop = %v, want [0 2] (identity + order preserved)", got)
	}
	if q.len() != 2 {
		t.Fatalf("len = %d, want 2", q.len())
	}
}

// TestPendingQueuePromotesSameSenderInOrder checks the core invariant: a sender
// with several deferred transactions hands them out one at a time, in source
// order, across dequeue/placed cycles — never a later nonce before an earlier.
func TestPendingQueuePromotesSameSenderInOrder(t *testing.T) {
	s := common.HexToAddress("0x1")
	q := newPendingQueue(PendingFIFO)
	for _, seq := range []uint64{0, 1, 2} {
		q.enqueue(pe(seq, s, 100))
	}
	if q.len() != 3 {
		t.Fatalf("len = %d, want 3", q.len())
	}
	if got := seqsOf(q.ready); len(got) != 1 || got[0] != 0 {
		t.Fatalf("ready = %v, want [0]", got)
	}
	if got := seqsOf(q.blocked[s]); len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("blocked = %v, want [1 2]", got)
	}

	var order []uint64
	for q.len() > 0 {
		e, ok := q.dequeue()
		if !ok {
			t.Fatalf("dequeue returned !ok with len %d", q.len())
		}
		order = append(order, e.sequence)
		q.placed(e.sender) // every one is "placed" → promote next
	}
	if len(order) != 3 || order[0] != 0 || order[1] != 1 || order[2] != 2 {
		t.Fatalf("dequeue order = %v, want [0 1 2]", order)
	}
	if q.hasSender(s) {
		t.Fatalf("sender still tracked after draining")
	}
	if q.len() != 0 {
		t.Fatalf("len = %d after drain, want 0", q.len())
	}
}

// TestPendingQueueRestoreKeepsSenderPlace verifies that a dequeued transaction
// that did not fit and is restored stays the sender's earliest — it is handed
// out again before any blocked sibling, and nothing is promoted past it.
func TestPendingQueueRestoreKeepsSenderPlace(t *testing.T) {
	s := common.HexToAddress("0x2")
	q := newPendingQueue(PendingFIFO)
	q.enqueue(pe(0, s, 100)) // ready
	q.enqueue(pe(1, s, 100)) // blocked behind 0

	e, _ := q.dequeue()
	if e.sequence != 0 {
		t.Fatalf("first dequeue = %d, want 0", e.sequence)
	}
	q.restore(e) // didn't fit

	if got := seqsOf(q.ready); len(got) != 1 || got[0] != 0 {
		t.Fatalf("ready after restore = %v, want [0]", got)
	}
	if got := seqsOf(q.blocked[s]); len(got) != 1 || got[0] != 1 {
		t.Fatalf("blocked after restore = %v, want [1] (no promotion)", got)
	}
	if e2, _ := q.dequeue(); e2.sequence != 0 {
		t.Fatalf("second dequeue = %d, want 0 (restored stays earliest)", e2.sequence)
	}
}

// TestPendingQueueGasDescOrdersByGasButKeepsSenderOrder checks the priority
// only reorders across senders: PendingGasDesc hands out the largest reservation
// first among distinct senders, but a sender's own transactions stay in nonce
// order regardless of gas (the later, larger one waits in the blocked pool).
func TestPendingQueueGasDescOrdersByGasButKeepsSenderOrder(t *testing.T) {
	a := common.HexToAddress("0xa")
	b := common.HexToAddress("0xb")
	c := common.HexToAddress("0xc")

	gas := newPendingQueue(PendingGasDesc)
	gas.enqueue(pe(0, a, 21_000))
	gas.enqueue(pe(1, b, 100_000))
	gas.enqueue(pe(2, c, 50_000))
	var order []uint64
	for {
		e, ok := gas.dequeue()
		if !ok {
			break
		}
		order = append(order, e.sequence)
		gas.placed(e.sender)
	}
	// seq 1 (100k) > seq 2 (50k) > seq 0 (21k).
	if len(order) != 3 || order[0] != 1 || order[1] != 2 || order[2] != 0 {
		t.Fatalf("gasdesc order = %v, want [1 2 0]", order)
	}

	// Same sender, earlier nonce smaller gas than later: nonce order must win.
	perSender := newPendingQueue(PendingGasDesc)
	perSender.enqueue(pe(0, a, 21_000))  // ready (earliest)
	perSender.enqueue(pe(1, a, 500_000)) // larger but later → blocked
	if e, _ := perSender.dequeue(); e.sequence != 0 {
		t.Fatalf("same-sender gasdesc dequeue = %d, want 0 (nonce order beats gas)", e.sequence)
	}
}

// TestPendingQueueHasSenderAndLenWithOnlyReady confirms a sender with a single
// (ready, no blocked) transaction is still "tracked" and counted.
func TestPendingQueueHasSenderAndLenWithOnlyReady(t *testing.T) {
	s := common.HexToAddress("0x3")
	q := newPendingQueue(PendingFIFO)
	q.enqueue(pe(0, s, 100))
	if !q.hasSender(s) {
		t.Fatalf("hasSender false for an outstanding sender with only a ready tx")
	}
	if q.len() != 1 {
		t.Fatalf("len = %d, want 1", q.len())
	}
	e, _ := q.dequeue()
	q.placed(e.sender)
	if q.hasSender(s) {
		t.Fatalf("hasSender true after the sender's only tx was placed")
	}
	if q.len() != 0 {
		t.Fatalf("len = %d, want 0", q.len())
	}
}

// TestPendingQueueOldestBatch pins oldestBatch: MaxUint64 on an empty queue, the
// minimum over ready entries otherwise, and recomputed after placed promotes a
// sibling.
func TestPendingQueueOldestBatch(t *testing.T) {
	a := common.HexToAddress("0xa")
	b := common.HexToAddress("0xb")
	q := newPendingQueue(PendingFIFO)
	if got := q.oldestBatch(); got != math.MaxUint64 {
		t.Fatalf("empty oldestBatch = %d, want MaxUint64", got)
	}
	q.enqueue(peb(0, b, 3))
	q.enqueue(peb(1, b, 9)) // blocked behind seq 0
	q.enqueue(peb(2, a, 7))
	if got := q.oldestBatch(); got != 3 {
		t.Fatalf("oldestBatch = %d, want 3", got)
	}
	e, ok := q.dequeue() // FIFO: seq 0 (batch 3)
	if !ok || e.sequence != 0 {
		t.Fatalf("dequeue = (%d,%v), want seq 0", e.sequence, ok)
	}
	q.placed(e.sender) // seq 0 placed; seq 1 (batch 9) promoted
	if got := q.oldestBatch(); got != 7 {
		t.Fatalf("oldestBatch after placing the batch-3 entry = %d, want 7", got)
	}
}
