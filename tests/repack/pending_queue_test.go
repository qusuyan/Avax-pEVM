package repack

import (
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
