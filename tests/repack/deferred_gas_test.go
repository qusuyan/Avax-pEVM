package repack

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"sort"
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
)

// These tests cover how the schedule-emitting policies lay a block out for the
// deterministic executors' deferring clock: an execution task takes the room
// on a worker's clock that its transaction's clock gas needs, and the gas the
// transaction defers counts against the worker's gas limit instead. See
// doc/deferred_sstore_worker_gas_design.md.

func TestTxMetadataClockGas(t *testing.T) {
	const fallback = uint64(500)
	for _, tc := range []struct {
		name         string
		meta         TxMetadata
		wantClock    uint64
		wantDeferred uint64
	}{
		{name: "nothing deferred", meta: TxMetadata{GasUsed: 100}, wantClock: 100, wantDeferred: 0},
		{name: "partly deferred", meta: TxMetadata{GasUsed: 100, DeferredGas: 60}, wantClock: 40, wantDeferred: 60},
		// An execution task is never empty on the clock: at least one gas of
		// what the transaction uses stays there.
		{name: "all deferred", meta: TxMetadata{GasUsed: 100, DeferredGas: 100}, wantClock: 1, wantDeferred: 99},
		{name: "one gas used and deferred", meta: TxMetadata{GasUsed: 1, DeferredGas: 1}, wantClock: 1, wantDeferred: 0},
		// Without gas metadata the transaction's gas limit stands in for the gas
		// used, and none of it is known to be deferred.
		{name: "no gas metadata", meta: TxMetadata{}, wantClock: fallback, wantDeferred: 0},
		{name: "no gas metadata, stray deferred gas", meta: TxMetadata{DeferredGas: 60}, wantClock: fallback, wantDeferred: 0},
		// Deferred gas is a part of the gas used and can never exceed it.
		{name: "more deferred than used", meta: TxMetadata{GasUsed: 100, DeferredGas: 150}, wantClock: 1, wantDeferred: 99},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.meta.ClockGas(fallback); got != tc.wantClock {
				t.Fatalf("ClockGas: got %d want %d", got, tc.wantClock)
			}
			if got := tc.meta.EffectiveDeferredGas(); got != tc.wantDeferred {
				t.Fatalf("EffectiveDeferredGas: got %d want %d", got, tc.wantDeferred)
			}
			if got, want := tc.meta.ClockGas(fallback)+tc.meta.EffectiveDeferredGas(), tc.meta.EffectiveGas(fallback); got != want {
				t.Fatalf("clock gas + deferred gas: got %d want EffectiveGas %d", got, want)
			}
			if tc.meta.ClockGas(fallback) == 0 {
				t.Fatalf("ClockGas is zero")
			}
		})
	}
}

func TestPackedBlockPaddingGasCountsDeferredGas(t *testing.T) {
	const limit = uint64(100)
	block := PackedBlock{QueueGasUsed: []uint64{30, 100, 0}}
	if got, want := block.PaddingGas(limit), uint64(70+0+100); got != want {
		t.Fatalf("padding without deferred gas: got %d want %d", got, want)
	}
	// Deferred gas uses a worker's gas limit on top of where its clock ends.
	block.QueueDeferredGas = []uint64{50, 0, 100}
	if got, want := block.PaddingGas(limit), uint64(20+0+0); got != want {
		t.Fatalf("padding with deferred gas: got %d want %d", got, want)
	}
	// A worker reported one gas over the limit, as ConflictAwarePolicy does on
	// an exact fit, has no padding.
	over := PackedBlock{QueueGasUsed: []uint64{51}, QueueDeferredGas: []uint64{50}}
	if got := over.PaddingGas(limit); got != 0 {
		t.Fatalf("padding of a worker over the limit: got %d want 0", got)
	}
}

// TestFindGapDeferredGas pins what deferred gas adds to findGap. Its
// behavior with nothing deferred is pinned by
// TestCrossWorkerIntervalFindGapDirect.
func TestFindGapDeferredGas(t *testing.T) {
	const limit = uint64(100)
	type want struct {
		ok       bool
		startGas uint64
	}
	exec := func(start, end, txGasLimit, deferred uint64) queueEntry {
		return queueEntry{startGas: start, endGas: end, txGasLimit: txGasLimit, deferredGas: deferred}
	}
	val := func(start, end uint64) queueEntry { return queueEntry{startGas: start, endGas: end} }

	for _, tc := range []struct {
		name  string
		tasks []queueEntry
		lo    uint64
		req   execRequest
		// limit is the candidate's queue gas limit when it is not 100.
		limit uint64
		// blockLimit is the block's gas limit when it differs from the
		// candidate's; zero means it does not.
		blockLimit uint64
		want       want
	}{
		// (1): the candidate's transaction gas limit fits below the gas limit as
		// the tasks before it have lowered it.
		{
			// The task before it lowers the gas limit to 60; at 10 a
			// transaction gas limit of 50 fits that exactly.
			name:  "(1) counts the deferred gas before the candidate",
			tasks: []queueEntry{exec(0, 10, 30, 40)},
			req:   execRequest{txGasLimit: 50, clockGas: 10},
			want:  want{ok: true, startGas: 10},
		},
		{
			name:  "(1) refuses one gas over",
			tasks: []queueEntry{exec(0, 10, 30, 40)},
			req:   execRequest{txGasLimit: 51, clockGas: 10},
			want:  want{ok: false},
		},
		{
			// Ahead of the task at 50 nothing has been deferred yet, so the
			// whole gas limit is there for a transaction gas limit of 80.
			name:  "(1) does not count the deferred gas after the candidate",
			tasks: []queueEntry{exec(50, 60, 10, 30)},
			req:   execRequest{txGasLimit: 80, clockGas: 10},
			want:  want{ok: true, startGas: 0},
		},

		// (2): the gap has to hold the candidate's clock gas, not all its gas.
		{
			name:  "(2) sizes an interior gap by clock gas",
			tasks: []queueEntry{val(30, 40)},
			req:   execRequest{txGasLimit: 50, clockGas: 10, deferredGas: 25},
			want:  want{ok: true, startGas: 0},
		},
		{
			name:  "(2) fills an interior gap exactly",
			tasks: []queueEntry{val(50, 60)},
			req:   execRequest{txGasLimit: 40, clockGas: 50},
			want:  want{ok: true, startGas: 0},
		},

		// (3): the candidate's deferred gas lowers the gas limit for the tasks
		// after it.
		{
			// The task at 50 needs the gas limit to stay above 50 + 40. Lowering
			// it by 10 leaves exactly that; the candidate backfills.
			name:  "(3) lets a candidate backfill while the later task still fits",
			tasks: []queueEntry{exec(50, 60, 40, 0)},
			req:   execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 10},
			want:  want{ok: true, startGas: 0},
		},
		{
			// Lowering it by 11 would not, so the candidate goes after that task.
			name:  "(3) sends the candidate after a task it would leave no room for",
			tasks: []queueEntry{exec(50, 60, 40, 0)},
			req:   execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 11},
			want:  want{ok: true, startGas: 60},
		},
		{
			// Two later tasks; only the last one is at risk, and the candidate
			// has to clear that one even though the first would have been fine.
			name:  "(3) clears the last task at risk",
			tasks: []queueEntry{exec(20, 30, 10, 0), exec(50, 60, 40, 0)},
			req:   execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 11},
			want:  want{ok: true, startGas: 60},
		},
		{
			// The gap after the task at risk is the first one to take, even
			// when a floor makes the search start before that task: the gap at
			// 15 holds the candidate but is ahead of the task at 40.
			name:  "(3) takes the first gap after the task at risk",
			tasks: []queueEntry{val(0, 10), exec(40, 50, 60, 0), val(80, 81)},
			lo:    15,
			req:   execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 11},
			want:  want{ok: true, startGas: 50},
		},
		{
			// The task at 0 has no room to spare, but a candidate held at or
			// above 20 by its floor comes after it and lowers nothing for it.
			name:  "(3) does not concern a task before the candidate",
			tasks: []queueEntry{exec(0, 10, 100, 0), val(11, 12)},
			lo:    20,
			req:   execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 10},
			want:  want{ok: true, startGas: 20},
		},
		{
			// A later task's own deferred gas lowers the gas limit when it ends,
			// not for itself: 50 + 40 fits 100 - 10.
			name:  "(3) does not count a later task's own deferred gas against it",
			tasks: []queueEntry{exec(50, 60, 40, 10)},
			req:   execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 10},
			want:  want{ok: true, startGas: 0},
		},

		{
			// The task at 50 already has 40 deferred before it, so it needs the
			// gas limit to stay above 50 + 20 + 40. Lowering 200 by another 60
			// leaves that, and the candidate goes into the gap at 10.
			name:  "(3) counts the deferred gas before the later task once",
			tasks: []queueEntry{exec(0, 10, 30, 40), exec(50, 60, 20, 0)},
			req:   execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 60},
			limit: 200,
			want:  want{ok: true, startGas: 10},
		},

		// (4): the clock ends below the gas limit less all deferred gas.
		{
			// 10 of clock so far, 30 more for the candidate, 40 + 20 deferred.
			name:  "(4) holds the clock and all deferred gas exactly",
			tasks: []queueEntry{exec(0, 10, 30, 40)},
			req:   execRequest{txGasLimit: 20, clockGas: 30, deferredGas: 20},
			want:  want{ok: true, startGas: 10},
		},
		{
			name:  "(4) refuses one gas over",
			tasks: []queueEntry{exec(0, 10, 30, 40)},
			req:   execRequest{txGasLimit: 20, clockGas: 30, deferredGas: 21},
			want:  want{ok: false},
		},
		{
			// The queue's clock already runs to 95, which leaves 5 for deferred
			// gas, wherever on the clock the candidate itself goes.
			name:  "(4) holds for a validation task at the end of the queue, exactly",
			tasks: []queueEntry{val(90, 95)},
			req:   execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 5},
			want:  want{ok: true, startGas: 0},
		},
		{
			name:  "(4) holds for a validation task at the end of the queue, one gas over",
			tasks: []queueEntry{val(90, 95)},
			req:   execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 6},
			want:  want{ok: false},
		},
		{
			// The last task is stipend-inflated: its 10 of clock and 30 deferred
			// are more than its gas limit of 20, so (3) does not cover it.
			name:  "(4) counts what the last task defers, exactly",
			tasks: []queueEntry{exec(50, 60, 20, 30)},
			req:   execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 10},
			want:  want{ok: true, startGas: 0},
		},
		{
			name:  "(4) counts what the last task defers, one gas over",
			tasks: []queueEntry{exec(50, 60, 20, 30)},
			req:   execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 11},
			want:  want{ok: false},
		},
		{
			// A stipend-inflated candidate above the last task, held up by its
			// floor: it ends at 50 + 40, and with 10 deferred that fits 100.
			name:  "(4) counts the candidate's end from its floor, exactly",
			tasks: []queueEntry{val(0, 10)},
			lo:    50,
			req:   execRequest{txGasLimit: 30, clockGas: 40, deferredGas: 10},
			want:  want{ok: true, startGas: 50},
		},
		{
			name:  "(4) counts the candidate's end from its floor, one gas over",
			tasks: []queueEntry{val(0, 10)},
			lo:    50,
			req:   execRequest{txGasLimit: 30, clockGas: 41, deferredGas: 10},
			want:  want{ok: false},
		},
		{
			// A candidate with no deferred gas changes nothing for the tasks
			// already placed, so the search does not look at them. The queue
			// here is over its gas limit already, which the policy never leaves
			// behind on its own; the case pins that such a candidate is placed
			// by (1) and (2) alone, as before gas was deferred.
			name:  "a candidate with no deferred gas is not held to (3) and (4)",
			tasks: []queueEntry{exec(50, 100, 50, 10)},
			req:   execRequest{txGasLimit: 10, clockGas: 10},
			want:  want{ok: true, startGas: 0},
		},

		// A block widened by an oversized singleton: the tasks already placed
		// are held to the block's gas limit, the candidate to its own.
		{
			// A task was left above the candidate's gas limit. 125 of clock and
			// 25 deferred fit the block's 150 exactly.
			name:       "(4) holds placed tasks to the widened block gas limit",
			tasks:      []queueEntry{val(120, 125)},
			req:        execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 25},
			blockLimit: 150,
			want:       want{ok: true, startGas: 0},
		},
		{
			name:       "(4) refuses one gas over the widened block gas limit",
			tasks:      []queueEntry{val(120, 125)},
			req:        execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 26},
			blockLimit: 150,
			want:       want{ok: false},
		},
		{
			// The task at 60 needs the gas limit to stay above 120, which the
			// block's 150 does with 10 deferred ahead of it.
			name:       "(3) holds later tasks to the widened block gas limit",
			tasks:      []queueEntry{exec(60, 70, 60, 0)},
			req:        execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 10},
			blockLimit: 150,
			want:       want{ok: true, startGas: 0},
		},
		{
			// At gas 10 a transaction gas limit of 95 does not fit 100.
			name:       "(1) holds the candidate to its own gas limit in a widened block",
			tasks:      []queueEntry{val(120, 125)},
			lo:         10,
			req:        execRequest{txGasLimit: 95, clockGas: 10},
			blockLimit: 150,
			want:       want{ok: false},
		},
		{
			// A stipend-inflated candidate ends at 70 + 35, over 100.
			name:       "(4) holds the candidate's own end to its own gas limit in a widened block",
			tasks:      []queueEntry{val(0, 70)},
			req:        execRequest{txGasLimit: 20, clockGas: 35},
			blockLimit: 150,
			want:       want{ok: false},
		},
		{
			// An oversized candidate brings a gas limit wider than the block's
			// so far. The end of the queue is then held to the wider one.
			name:       "(4) holds placed tasks to an oversized candidate's gas limit",
			tasks:      []queueEntry{val(600, 601)},
			req:        execRequest{txGasLimit: 1400, clockGas: 100, deferredGas: 400},
			limit:      1402,
			blockLimit: 1000,
			want:       want{ok: true, startGas: 0},
		},
		{
			// So is a later task: the one at 403 needs the gas limit to stay
			// above 953, which 1402 does with 60 deferred ahead of it, where the
			// block's 1000 so far would not.
			name:       "(3) holds later tasks to an oversized candidate's gas limit",
			tasks:      []queueEntry{exec(403, 413, 550, 0)},
			req:        execRequest{txGasLimit: 1400, clockGas: 40, deferredGas: 60},
			limit:      1402,
			blockLimit: 1000,
			want:       want{ok: true, startGas: 0},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limit := limit
			if tc.limit != 0 {
				limit = tc.limit
			}
			blockLimit := limit
			if tc.blockLimit != 0 {
				blockLimit = tc.blockLimit
			}
			block := blockWithTasks(blockLimit, tc.tasks...)
			startGas, _, ok := block.findGap(0, tc.lo, tc.req, limit)
			if ok != tc.want.ok {
				t.Fatalf("ok: got %v want %v (startGas %d)", ok, tc.want.ok, startGas)
			}
			if ok && startGas != tc.want.startGas {
				t.Fatalf("startGas: got %d want %d", startGas, tc.want.startGas)
			}
		})
	}
}

// The queue keeps what the gap search reads off it up to date as tasks are
// inserted, in any order: its deferred gas, the deferred gas before each task,
// and the highest point that a task or any after it needs the gas limit to
// stay above.
func TestCrossQueueStateTracksDeferredGas(t *testing.T) {
	q := &crossQueueState{}
	q.insertTask(queueEntry{startGas: 50, endGas: 60, txGasLimit: 30, deferredGas: 7})
	q.insertTask(queueEntry{startGas: 90, endGas: 91})
	q.insertTask(queueEntry{startGas: 70, endGas: 80, txGasLimit: 5, deferredGas: 3})
	// Inserted between two tasks: the task before it now has a task after it
	// that needs more than it does, 70 + 5 + 7 against 50 + 30 + 0.
	if got := q.tasks[0].reservedFrom; got != 82 {
		t.Fatalf("after the insert in the middle, the first task's reservedFrom is %d, want 82", got)
	}
	if got := q.tasks[2].deferredBefore; got != 10 {
		t.Fatalf("after the insert in the middle, the last task's deferredBefore is %d, want 10", got)
	}
	// Inserted ahead of all of them: its deferred gas is before each.
	q.insertTask(queueEntry{startGas: 0, endGas: 10, txGasLimit: 40, deferredGas: 20})

	if q.deferredGas != 30 {
		t.Fatalf("queue deferred gas %d, want 30", q.deferredGas)
	}
	type derived struct{ startGas, deferredBefore, reservedFrom uint64 }
	want := []derived{
		{startGas: 0, deferredBefore: 0, reservedFrom: 102},   // max(0+40+0, 100, 102)
		{startGas: 50, deferredBefore: 20, reservedFrom: 102}, // max(50+30+20, 102)
		{startGas: 70, deferredBefore: 27, reservedFrom: 102}, // 70+5+27
		{startGas: 90, deferredBefore: 30, reservedFrom: 0},   // a validation, nothing after it
	}
	if len(q.tasks) != len(want) {
		t.Fatalf("%d tasks, want %d", len(q.tasks), len(want))
	}
	for i, w := range want {
		got := derived{q.tasks[i].startGas, q.tasks[i].deferredBefore, q.tasks[i].reservedFrom}
		if got != w {
			t.Fatalf("task %d: %+v, want %+v", i, got, w)
		}
	}
}

// A validation task may not push a worker's clock into the part of its gas
// limit that deferred gas has taken.
func TestFindValGapDeferredGas(t *testing.T) {
	const limit = uint64(100)
	placedTasks := []queueEntry{{startGas: 0, endGas: 10, deferredGas: 40}}
	for _, tc := range []struct {
		name    string
		tasks   []queueEntry
		pending uint64
		lo      uint64
		wantOK  bool
	}{
		{name: "below the deferred gas", tasks: placedTasks, lo: 59, wantOK: true},
		{name: "into the deferred gas", tasks: placedTasks, lo: 60, wantOK: false},
		// The candidate's own execution task is not on the queue yet.
		{name: "below pending deferred gas", pending: 40, lo: 59, wantOK: true},
		{name: "into pending deferred gas", pending: 40, lo: 60, wantOK: false},
		{name: "placed and pending together", tasks: placedTasks, pending: 10, lo: 50, wantOK: false},
		{name: "nothing deferred", lo: 99, wantOK: true},
		// An oversized transaction can defer more than a later candidate's
		// whole limit; its worker then has no room for a validation at all.
		{name: "more deferred than the limit", tasks: []queueEntry{{startGas: 0, endGas: 10, deferredGas: 150}}, lo: 20, wantOK: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			block := blockWithTasks(limit, tc.tasks...)
			start, _, ok := block.findValGap(nil, 0, tc.lo, limit, tc.pending)
			if ok != tc.wantOK {
				t.Fatalf("ok: got %v want %v (start %d)", ok, tc.wantOK, start)
			}
			if ok && start != tc.lo {
				t.Fatalf("start: got %d want %d", start, tc.lo)
			}
		})
	}
}

// blockWithTasks returns a one-worker block under construction, with the given
// per-worker gas limit, whose worker holds the given tasks.
func blockWithTasks(blockGasLimit uint64, tasks ...queueEntry) *crossBlockState {
	block := newCrossBlockState(1, blockGasLimit)
	for _, task := range tasks {
		block.queues[0].insertTask(task)
	}
	return &block
}

func deferredCand(seq, gasLimit, gasUsed, deferredGas uint64, read, write AccessSet) Candidate {
	return Candidate{
		Tx:       types.NewTransaction(seq, common.Address{}, nil, gasLimit, nil, nil),
		Metadata: TxMetadata{GasUsed: gasUsed, DeferredGas: deferredGas, ReadSet: read, WriteSet: write},
		Sequence: seq,
		Sender:   common.BigToAddress(common.Big1),
	}
}

// requireWorkerGasLimits checks an emitted block the way a deterministic executor
// would account for it. Per worker, in clock order: tasks do not overlap; every
// execution task takes exactly its transaction's clock gas, and its
// transaction's gas limit fits, from where the task starts, below the gas limit
// less the deferred gas of the execution tasks before it; and the worker's
// clock ends below the gas limit less all of the worker's deferred gas.
func requireWorkerGasLimits(t *testing.T, block *PackedBlock, workers int) {
	t.Helper()
	type task struct {
		start, end  uint64
		exec        bool
		gasLimit    uint64
		deferredGas uint64
		seq         uint64
	}
	perWorker := make([][]task, workers)
	gasUsed := make([]uint64, workers)
	for _, tx := range block.Txs {
		meta, gasLimit := tx.Candidate.Metadata, tx.Candidate.Tx.Gas()
		if got, want := tx.Execute.EndGas-tx.Execute.StartGas, meta.ClockGas(gasLimit); got != want {
			t.Fatalf("tx %d: execution task spans %d on the clock, want its clock gas %d", tx.Candidate.Sequence, got, want)
		}
		if tx.Validate.StartGas < tx.Execute.EndGas+1 {
			t.Fatalf("tx %d: validation at %d does not clear its execution ending at %d", tx.Candidate.Sequence, tx.Validate.StartGas, tx.Execute.EndGas)
		}
		e, v := tx.Execute.WorkerID, tx.Validate.WorkerID
		perWorker[e] = append(perWorker[e], task{
			start: tx.Execute.StartGas, end: tx.Execute.EndGas, exec: true,
			gasLimit: gasLimit, deferredGas: meta.EffectiveDeferredGas(), seq: tx.Candidate.Sequence,
		})
		perWorker[v] = append(perWorker[v], task{start: tx.Validate.StartGas, end: tx.Validate.EndGas, seq: tx.Candidate.Sequence})
		gasUsed[e] += meta.EffectiveGas(gasLimit)
	}
	for w, tasks := range perWorker {
		sort.Slice(tasks, func(i, j int) bool { return tasks[i].start < tasks[j].start })
		var clock, deferred uint64
		for _, task := range tasks {
			if task.start < clock {
				t.Fatalf("worker %d: task of tx %d starts at %d, before the previous task ends at %d", w, task.seq, task.start, clock)
			}
			if task.exec {
				if task.start+task.gasLimit+deferred > block.GasLimit {
					t.Fatalf("worker %d: tx %d starts at %d with %d deferred before it, where its gas limit %d does not fit the gas limit %d",
						w, task.seq, task.start, deferred, task.gasLimit, block.GasLimit)
				}
				deferred += task.deferredGas
			}
			clock = task.end
		}
		if clock+deferred > block.GasLimit {
			t.Fatalf("worker %d: clock ends at %d with %d deferred, over the gas limit %d", w, clock, deferred, block.GasLimit)
		}
		if gasUsed[w] > block.GasLimit {
			t.Fatalf("worker %d: its transactions use %d gas, over the gas limit %d", w, gasUsed[w], block.GasLimit)
		}
		if block.QueueGasUsed[w] < clock {
			t.Fatalf("worker %d: QueueGasUsed %d is below where its clock ends, %d", w, block.QueueGasUsed[w], clock)
		}
		if block.QueueDeferredGas[w] != deferred {
			t.Fatalf("worker %d: QueueDeferredGas %d, want %d", w, block.QueueDeferredGas[w], deferred)
		}
	}
}

// requireDependencyFloors checks that a block's schedule keeps each transaction
// behind the transactions before it that it depends on: an execution starts at
// least two gas after the validation of the latest earlier writer of anything
// it reads, and a validation at least two gas after the validation of the
// latest earlier transaction that wrote what it writes or read what it writes.
// The block's transactions must have been offered to the policy in sequence
// order, which packAll sees to.
func requireDependencyFloors(t *testing.T, block *PackedBlock) {
	t.Helper()
	txs := append([]PackedTx(nil), block.Txs...)
	sort.Slice(txs, func(i, j int) bool { return txs[i].Candidate.Sequence < txs[j].Candidate.Sequence })
	lastWrite, lastRead := map[string]uint64{}, map[string]uint64{}
	for _, tx := range txs {
		meta, seq := tx.Candidate.Metadata, tx.Candidate.Sequence
		for k := range meta.ReadSet {
			if v, ok := lastWrite[k]; ok && tx.Execute.StartGas < v+2 {
				t.Fatalf("tx %d executes at %d, not clear of the validation at %d of an earlier writer of %s", seq, tx.Execute.StartGas, v, k)
			}
		}
		for k := range meta.WriteSet {
			if v, ok := lastWrite[k]; ok && tx.Validate.StartGas < v+2 {
				t.Fatalf("tx %d validates at %d, not clear of the validation at %d of an earlier writer of %s", seq, tx.Validate.StartGas, v, k)
			}
			if v, ok := lastRead[k]; ok && tx.Validate.StartGas < v+2 {
				t.Fatalf("tx %d validates at %d, not clear of the validation at %d of an earlier reader of %s", seq, tx.Validate.StartGas, v, k)
			}
		}
		for k := range meta.WriteSet {
			lastWrite[k] = max(lastWrite[k], tx.Validate.StartGas)
		}
		for k := range meta.ReadSet {
			lastRead[k] = max(lastRead[k], tx.Validate.StartGas)
		}
	}
}

// packAll feeds candidates to a policy in order, re-offering what a block had
// no room for to the next one, and returns the emitted blocks. A candidate is
// never re-offered to the block that deferred it, so that every block's
// transactions reached the policy in sequence order.
func packAll(t *testing.T, policy Policy, candidates []Candidate) []*PackedBlock {
	t.Helper()
	var blocks []*PackedBlock
	pending := candidates
	for round := 0; len(pending) > 0; round++ {
		if round > len(candidates)+1 {
			t.Fatalf("%s: %d candidates still pending after %d blocks", policy.Name(), len(pending), round)
		}
		var deferred []Candidate
		sealed := false
		for i, cand := range pending {
			res, err := policy.PushCandidate(cand)
			if err != nil {
				t.Fatalf("%s: push candidate %d: %v", policy.Name(), cand.Sequence, err)
			}
			if res.EmittedBlock != nil {
				// The block sealed without this candidate: it and everything
				// after it go to the next block.
				blocks = append(blocks, res.EmittedBlock)
				deferred = append(deferred, pending[i:]...)
				sealed = true
				break
			}
			if !res.CandidateIncluded {
				deferred = append(deferred, cand)
			}
		}
		if !sealed {
			// Nothing sealed the open block; seal it so the rest can retry.
			block, _, err := policy.ForceEmitCurrent()
			if err != nil {
				t.Fatalf("%s: force emit: %v", policy.Name(), err)
			}
			if block != nil {
				blocks = append(blocks, block)
			}
		}
		pending = deferred
	}
	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("%s: force emit: %v", policy.Name(), err)
	}
	if block != nil {
		blocks = append(blocks, block)
	}
	return blocks
}

// crossWorkerPolicies returns a policy for every registered configuration of
// CrossWorkerTunablePolicy.
func crossWorkerPolicies(t *testing.T, constraints Constraints) []Policy {
	t.Helper()
	var policies []Policy
	for _, policy := range scheduleEmittingPolicies(t, constraints) {
		if _, ok := policy.(*CrossWorkerTunablePolicy); ok {
			policies = append(policies, policy)
		}
	}
	return policies
}

func scheduleEmittingPolicies(t *testing.T, constraints Constraints) []Policy {
	t.Helper()
	names := []string{"conflict_aware"}
	for name := range tunableConfigs {
		names = append(names, name)
	}
	sort.Strings(names)
	policies := make([]Policy, 0, len(names))
	for _, name := range names {
		policy, err := NewPolicyByName(name, constraints)
		if err != nil {
			t.Fatalf("policy %s: %v", name, err)
		}
		policies = append(policies, policy)
	}
	return policies
}

// Whatever mix of transactions a policy is given, every block it emits must
// respect each worker's gas limit as the deterministic executors account for it,
// and keep dependent transactions in order.
func TestScheduleEmittingPoliciesRespectWorkerGasLimits(t *testing.T) {
	const numKeys = 12
	for _, cfg := range []struct {
		name       string
		workers    uint64
		queueLimit uint64
		seed       uint64
		// odd adds transactions whose gas limit is over the per-worker limit,
		// which widen their block, and transactions that use more than their
		// gas limit, as call stipends make them.
		odd bool
	}{
		{name: "3 workers", workers: 3, queueLimit: 1_000_000, seed: 7},
		{name: "2 workers, oversized and stipend-inflated", workers: 2, queueLimit: 450_000, seed: 10, odd: true},
		// With little room a worker's gas limit is what stops most placements.
		{name: "2 workers, tight", workers: 2, queueLimit: 450_000, seed: 8},
		{name: "1 worker, tight", workers: 1, queueLimit: 450_000, seed: 9},
	} {
		constraints, err := NormalizeConstraints(Constraints{Workers: cfg.workers, GasLimit: cfg.queueLimit, LookaheadBatches: 1000})
		if err != nil {
			t.Fatalf("constraints: %v", err)
		}
		for _, policy := range scheduleEmittingPolicies(t, constraints) {
			t.Run(cfg.name+"/"+policy.Name(), func(t *testing.T) {
				rng := rand.New(rand.NewPCG(cfg.seed, 11))
				key := func() string { return fmt.Sprintf("k%d", rng.IntN(numKeys)) }
				var candidates []Candidate
				for seq := uint64(0); seq < 200; seq++ {
					gasUsed := 21_000 + rng.Uint64N(180_000)
					// Most transactions defer a large part of their gas, as
					// write-heavy ones do; some defer nothing; and a few carry
					// metadata that claims all of their gas or more is deferred.
					var deferredGas uint64
					switch rng.IntN(8) {
					case 0, 1:
					case 2:
						deferredGas = gasUsed + rng.Uint64N(1_000)
					default:
						deferredGas = (gasUsed - 21_000) * rng.Uint64N(101) / 100
					}
					// A transaction that uses its whole gas limit is the case in
					// which rule 4, and not rule 1, decides.
					gasLimit := gasUsed
					if rng.IntN(3) != 0 {
						gasLimit += rng.Uint64N(50_000)
					}
					if cfg.odd {
						switch rng.IntN(12) {
						case 0:
							gasLimit = cfg.queueLimit + 1 + rng.Uint64N(300_000)
						case 1, 2:
							gasLimit = gasUsed - rng.Uint64N(6_900)
						}
					}
					read, write := AccessSet{}, AccessSet{}
					if rng.IntN(3) == 0 {
						read[key()] = struct{}{}
					}
					if rng.IntN(3) == 0 {
						write[key()] = struct{}{}
					}
					candidates = append(candidates, deferredCand(seq, gasLimit, gasUsed, deferredGas, read, write))
				}

				blocks := packAll(t, policy, candidates)
				packed := 0
				var deferred uint64
				for _, block := range blocks {
					requireWorkerGasLimits(t, block, int(cfg.workers))
					requireDependencyFloors(t, block)
					packed += len(block.Txs)
					for _, d := range block.QueueDeferredGas {
						deferred += d
					}
				}
				if packed != len(candidates) {
					t.Fatalf("packed %d of %d candidates", packed, len(candidates))
				}
				if deferred == 0 {
					t.Fatalf("no block reports any deferred gas")
				}
			})
		}
	}
}

// The same check on small numbers, where exact fits are common, and with half
// of the transactions using more than their gas limit, as call stipends make
// them. For those rule 4 is not implied by rule 1.
func TestScheduleEmittingPoliciesRespectWorkerGasLimitsAtExactFits(t *testing.T) {
	for _, workers := range []uint64{2, 3} {
		constraints, err := NormalizeConstraints(Constraints{Workers: workers, GasLimit: 1_000, LookaheadBatches: 1000})
		if err != nil {
			t.Fatalf("constraints: %v", err)
		}
		for _, name := range []string{"conflict_aware", "cw_baseline", "cross_worker", "cw_bestfit", "cw_exec_ll", "cw_val_early"} {
			t.Run(fmt.Sprintf("%d workers/%s", workers, name), func(t *testing.T) {
				for seed := uint64(0); seed < 150; seed++ {
					policy, err := NewPolicyByName(name, constraints)
					if err != nil {
						t.Fatalf("policy: %v", err)
					}
					rng := rand.New(rand.NewPCG(seed, 23))
					var candidates []Candidate
					for seq := uint64(0); seq < 12; seq++ {
						gasUsed := 20 + rng.Uint64N(440)
						deferredGas := gasUsed * rng.Uint64N(100) / 100
						gasLimit := gasUsed + rng.Uint64N(60)
						if rng.IntN(2) == 0 {
							gasLimit = gasUsed - rng.Uint64N(min(gasUsed-1, 50))
						}
						read, write := AccessSet{}, AccessSet{}
						if rng.IntN(3) == 0 {
							read[fmt.Sprintf("k%d", rng.IntN(3))] = struct{}{}
						}
						if rng.IntN(3) == 0 {
							write[fmt.Sprintf("k%d", rng.IntN(3))] = struct{}{}
						}
						candidates = append(candidates, deferredCand(seq, gasLimit, gasUsed, deferredGas, read, write))
					}
					packed := 0
					for _, block := range packAll(t, policy, candidates) {
						requireWorkerGasLimits(t, block, int(workers))
						requireDependencyFloors(t, block)
						packed += len(block.Txs)
					}
					if packed != len(candidates) {
						t.Fatalf("seed %d: packed %d of %d candidates", seed, packed, len(candidates))
					}
				}
			})
		}
	}
}

// Two transactions that use their whole gas limit and together need two gas
// more than a worker's gas limit: the second one's gas limit fits where the
// first one's tasks end, at 502, and so does its execution task, but its
// validation task
// would take the worker's clock into the part of the gas limit that its
// deferred gas uses.
// No configuration may put both in one block, wherever it looks for the
// validation task's place.
func TestCrossWorkerPoliciesCountPendingDeferredGasForValidation(t *testing.T) {
	constraints, err := NormalizeConstraints(Constraints{Workers: 1, GasLimit: 1_000, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	for _, policy := range crossWorkerPolicies(t, constraints) {
		t.Run(policy.Name(), func(t *testing.T) {
			blocks := packAll(t, policy, []Candidate{
				deferredCand(0, 500, 500, 0, nil, AccessSet{"a": {}}),
				deferredCand(1, 498, 498, 400, nil, AccessSet{"b": {}}),
			})
			packed := 0
			for _, block := range blocks {
				requireWorkerGasLimits(t, block, 1)
				packed += len(block.Txs)
			}
			if packed != 2 {
				t.Fatalf("packed %d of 2 candidates", packed)
			}
			if len(blocks) != 2 {
				t.Fatalf("candidates were packed into %d blocks, want one each", len(blocks))
			}
		})
	}
}

// Once an oversized singleton has widened a block, the tasks above the normal
// limit are held to the widened one. A later candidate is placed below them
// whether or not it defers gas, as long as the widened gas limit holds what it
// defers.
func TestCrossWorkerDeferringCandidateJoinsWidenedBlock(t *testing.T) {
	for _, tc := range []struct {
		deferredGas uint64
		wantPlaced  bool
	}{
		{deferredGas: 0, wantPlaced: true},
		{deferredGas: 1, wantPlaced: true},
		// The worker with room below its tasks runs to 1404 on its clock, which
		// leaves 48 of the widened gas limit of 1452.
		{deferredGas: 48, wantPlaced: true},
		{deferredGas: 49, wantPlaced: false},
	} {
		t.Run(fmt.Sprintf("deferring %d", tc.deferredGas), func(t *testing.T) {
			constraints, err := NormalizeConstraints(Constraints{Workers: 2, GasLimit: 1_000, LookaheadBatches: 1000})
			if err != nil {
				t.Fatalf("constraints: %v", err)
			}
			policy, err := NewPolicyByName("cross_worker", constraints)
			if err != nil {
				t.Fatalf("policy: %v", err)
			}
			// Two oversized transactions, the second behind the first, leave
			// both workers with tasks above 1000: worker 0 is taken from gas 0
			// to 1402, worker 1 has [10, 1403) free.
			for _, cand := range []Candidate{
				deferredCand(0, 1_400, 0, 0, AccessSet{"k": {}}, nil),
				deferredCand(1, 1_450, 10, 0, nil, AccessSet{"k": {}}),
			} {
				res, err := policy.PushCandidate(cand)
				if err != nil || !res.CandidateIncluded {
					t.Fatalf("candidate %d: included=%v err=%v", cand.Sequence, res.CandidateIncluded, err)
				}
			}
			res, err := policy.PushCandidate(deferredCand(2, 400, 300, tc.deferredGas, nil, AccessSet{"z": {}}))
			if err != nil {
				t.Fatalf("candidate 2: %v", err)
			}
			if res.CandidateIncluded != tc.wantPlaced {
				t.Fatalf("candidate 2 placed=%v, want %v", res.CandidateIncluded, tc.wantPlaced)
			}
			block := res.EmittedBlock
			if tc.wantPlaced {
				if block, _, err = policy.ForceEmitCurrent(); err != nil {
					t.Fatalf("force emit: %v", err)
				}
			}
			if block == nil {
				t.Fatalf("no block: the candidate was neither placed nor did it seal the block")
			}
			if block.GasLimit != 1_452 {
				t.Fatalf("block gas limit %d, want it widened to 1452", block.GasLimit)
			}
			requireWorkerGasLimits(t, block, 2)
		})
	}
}

// In a widened block a later candidate is still placed against its own limit:
// it goes into the room below 1000 and not above the oversized tasks.
func TestCrossWorkerCandidateKeepsItsOwnLimitInWidenedBlock(t *testing.T) {
	constraints, err := NormalizeConstraints(Constraints{Workers: 2, GasLimit: 1_000, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	policy, err := NewPolicyByName("cw_bestfit", constraints)
	if err != nil {
		t.Fatalf("policy: %v", err)
	}
	for _, cand := range []Candidate{
		deferredCand(0, 1_400, 0, 0, AccessSet{"k": {}}, nil),
		deferredCand(1, 1_450, 10, 0, nil, AccessSet{"k": {}}),
		deferredCand(2, 40, 30, 0, nil, AccessSet{"z": {}}),
	} {
		res, err := policy.PushCandidate(cand)
		if err != nil || !res.CandidateIncluded {
			t.Fatalf("candidate %d: included=%v err=%v", cand.Sequence, res.CandidateIncluded, err)
		}
	}
	block, _, err := policy.ForceEmitCurrent()
	if err != nil || block == nil {
		t.Fatalf("force emit: block=%v err=%v", block, err)
	}
	requireWorkerGasLimits(t, block, 2)
	for _, tx := range block.Txs {
		if tx.Candidate.Sequence == 2 && (tx.Execute.WorkerID != 1 || tx.Execute.StartGas != 10) {
			t.Fatalf("candidate 2 executes on worker %d at %d, want worker 1 at 10", tx.Execute.WorkerID, tx.Execute.StartGas)
		}
	}
}

// A candidate that fits nowhere against its own limit seals a widened block,
// even though the block's wider limit would have room for it.
func TestCrossWorkerWidenedBlockIsFullForCandidateOverItsOwnLimit(t *testing.T) {
	constraints, err := NormalizeConstraints(Constraints{Workers: 2, GasLimit: 1_000, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	byName, err := NewPolicyByName("cross_worker", constraints)
	if err != nil {
		t.Fatalf("policy: %v", err)
	}
	policy := byName.(*CrossWorkerTunablePolicy)
	// Worker 0 is taken from gas 0 to 1402, worker 1 has [10, 1403) free.
	pushIncluded(t, policy, deferredCand(0, 1_400, 0, 0, AccessSet{"k": {}}, nil), "first oversized")
	pushIncluded(t, policy, deferredCand(1, 1_450, 10, 0, nil, AccessSet{"k": {}}), "second oversized")
	// At gas 10 a gas limit of 995 is over 1000, though not over 1452.
	res, err := policy.PushCandidate(deferredCand(2, 995, 100, 0, nil, AccessSet{"z": {}}))
	if err != nil {
		t.Fatalf("candidate 2: %v", err)
	}
	if res.CandidateIncluded || res.EmittedBlock == nil {
		t.Fatalf("candidate 2: included=%v emitted=%v, want it to seal the block", res.CandidateIncluded, res.EmittedBlock != nil)
	}
}

// The widened limit belongs to the block the oversized transaction is in. The
// next block starts from the constraints' limit again.
func TestCrossWorkerBlockAfterWidenedBlockHasNormalLimit(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 1, 1_000)
	blocks := packAll(t, policy, []Candidate{
		deferredCand(0, 500, 500, 0, nil, AccessSet{"a": {}}),
		deferredCand(1, 1_400, 1_400, 0, nil, AccessSet{"b": {}}),
		deferredCand(2, 500, 500, 0, nil, AccessSet{"c": {}}),
		deferredCand(3, 300, 300, 200, nil, AccessSet{"d": {}}),
	})
	var limits []uint64
	for _, block := range blocks {
		requireWorkerGasLimits(t, block, 1)
		limits = append(limits, block.GasLimit)
	}
	if want := []uint64{1_000, 1_402, 1_000}; !reflect.DeepEqual(limits, want) {
		t.Fatalf("block gas limits %v, want %v", limits, want)
	}
}

// Above the worker's last task, too, a candidate is held to its own limit and
// not to the widened block's: it has to start at 13, after the validation of
// the oversized transaction it reads from, and 13 + 995 is over 1000.
func TestCrossWorkerCandidateKeepsItsOwnLimitAboveWidenedTasks(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 1, 1_000)
	pushIncluded(t, policy, deferredCand(0, 1_400, 10, 0, nil, AccessSet{"a": {}}), "oversized")
	res, err := policy.PushCandidate(deferredCand(1, 995, 100, 0, AccessSet{"a": {}}, nil))
	if err != nil {
		t.Fatalf("second candidate: %v", err)
	}
	if res.CandidateIncluded || res.EmittedBlock != nil {
		t.Fatalf("second candidate: included=%v emitted=%v, want it deferred with the block left open", res.CandidateIncluded, res.EmittedBlock != nil)
	}
}

// With a fixed probe, the probe is tried against the limit of the candidate
// that found no room. For an oversized candidate that is its widened limit,
// under which the queue still has room for the probe: the block stays open.
func TestCrossWorkerMarkFullProbesAgainstTheCandidatesLimit(t *testing.T) {
	policy, err := NewCrossWorkerTunablePolicy(
		Constraints{Workers: 1, GasLimit: 100_000, LookaheadBatches: 1},
		CrossWorkerTunableConfig{PolicyName: "probe", Exec: ExecMinGap, Val: ValMinGap, MarkFullProbeGas: 21_000},
	)
	if err != nil {
		t.Fatalf("new policy: %v", err)
	}
	pushIncluded(t, policy, deferredCand(0, 90_000, 90_000, 0, nil, AccessSet{"a": {}}), "first")
	res, err := policy.PushCandidate(deferredCand(1, 140_000, 100, 0, nil, AccessSet{"b": {}}))
	if err != nil {
		t.Fatalf("oversized candidate: %v", err)
	}
	if res.CandidateIncluded || res.EmittedBlock != nil {
		t.Fatalf("oversized candidate: included=%v emitted=%v, want it deferred with the block left open", res.CandidateIncluded, res.EmittedBlock != nil)
	}
}

// A queue of a widened block is not full for a candidate that has a place on
// it. The candidate here has one for its execution task, below the tasks above
// the normal limit, but none for its validation, which has to follow a
// validation up there. It is deferred and the block stays open, whether or not
// it defers gas.
func TestCrossWorkerWidenedBlockStaysOpenForDeferringCandidate(t *testing.T) {
	for _, deferredGas := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("deferring %d", deferredGas), func(t *testing.T) {
			// A configuration that keeps a validation on its execution's worker:
			// worker 0 is taken from gas 0 to 1402, worker 1 has [10, 1403) free.
			constraints, err := NormalizeConstraints(Constraints{Workers: 2, GasLimit: 1_000, LookaheadBatches: 1000})
			if err != nil {
				t.Fatalf("constraints: %v", err)
			}
			byName, err := NewPolicyByName("cross_worker", constraints)
			if err != nil {
				t.Fatalf("policy: %v", err)
			}
			policy := byName.(*CrossWorkerTunablePolicy)
			pushIncluded(t, policy, deferredCand(0, 1_400, 0, 0, AccessSet{"k": {}}, nil), "first oversized")
			pushIncluded(t, policy, deferredCand(1, 1_450, 10, 0, nil, AccessSet{"k": {}}), "second oversized")
			res, err := policy.PushCandidate(deferredCand(2, 400, 300, deferredGas, nil, AccessSet{"k": {}}))
			if err != nil {
				t.Fatalf("candidate 2: %v", err)
			}
			if res.CandidateIncluded || res.EmittedBlock != nil {
				t.Fatalf("candidate 2: included=%v emitted=%v, want it deferred with the block left open", res.CandidateIncluded, res.EmittedBlock != nil)
			}
		})
	}
}

// Deferring gas moves it off the workers' clocks but not out of their gas limits.
func TestDeferredGasShortensClockNotGasUsed(t *testing.T) {
	const (
		workers     = 2
		queueLimit  = uint64(1_000_000)
		gasLimit    = uint64(120_000)
		gasUsed     = uint64(100_000)
		deferredGas = uint64(90_000)
		txCount     = 40
	)
	constraints, err := NormalizeConstraints(Constraints{Workers: workers, GasLimit: queueLimit, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	firstBlock := func(t *testing.T, name string, deferred uint64) *PackedBlock {
		t.Helper()
		policy, err := NewPolicyByName(name, constraints)
		if err != nil {
			t.Fatalf("policy %s: %v", name, err)
		}
		candidates := make([]Candidate, txCount)
		for i := range candidates {
			// Independent transactions: nothing but the gas limit limits a block.
			write := AccessSet{fmt.Sprintf("k%d", i): {}}
			candidates[i] = deferredCand(uint64(i), gasLimit, gasUsed, deferred, nil, write)
		}
		blocks := packAll(t, policy, candidates)
		for _, block := range blocks {
			requireWorkerGasLimits(t, block, workers)
		}
		return blocks[0]
	}
	// The most transactions of this size that fit on a worker: each uses
	// gasUsed, clock gas and deferred gas together, and the last one's gas
	// limit has to fit below the worker's gas limit as the others' deferred gas
	// has lowered it.
	const perWorker = (queueLimit-gasLimit)/gasUsed + 1

	// These policies keep a transaction's validation next to its execution, so
	// a worker's clock has no holes and the gas limit is all that limits a block:
	// it holds as many transactions as without deferral, in far less clock.
	for _, name := range []string{"conflict_aware", "cross_worker"} {
		t.Run(name, func(t *testing.T) {
			full, split := firstBlock(t, name, 0), firstBlock(t, name, deferredGas)
			if got, want := len(full.Txs), workers*int(perWorker); got != want {
				t.Fatalf("block holds %d transactions without deferred gas, want %d", got, want)
			}
			if len(split.Txs) != len(full.Txs) {
				t.Fatalf("block holds %d transactions with deferred gas, %d without", len(split.Txs), len(full.Txs))
			}
			for w := range split.QueueGasUsed {
				if got, want := split.QueueDeferredGas[w], perWorker*deferredGas; got != want {
					t.Fatalf("worker %d: %d deferred, want %d", w, got, want)
				}
				// The same use of the gas limit either way; the difference is all
				// off the clock.
				if got, want := split.QueueGasUsed[w]+split.QueueDeferredGas[w], full.QueueGasUsed[w]; got != want {
					t.Fatalf("worker %d: clock %d + deferred %d = %d, want the %d its clock ran to without deferral",
						w, split.QueueGasUsed[w], split.QueueDeferredGas[w], got, want)
				}
			}
		})
	}

	// The baseline scatters validation tasks over the workers, which fragments
	// their clocks and leaves gas limit unused. Shorter execution tasks fragment
	// less, so with deferral a block holds more, but still no more than fit
	// on the workers.
	t.Run("cw_baseline", func(t *testing.T) {
		full, split := firstBlock(t, "cw_baseline", 0), firstBlock(t, "cw_baseline", deferredGas)
		if len(split.Txs) <= len(full.Txs) {
			t.Fatalf("block holds %d transactions with deferred gas, no more than the %d without", len(split.Txs), len(full.Txs))
		}
		if got, most := len(split.Txs), workers*int(perWorker); got > most {
			t.Fatalf("block holds %d transactions, more than the %d that fit on the workers", got, most)
		}
	})
}

// A worker's capacity has to hold the validation task's bookkeeping too. That
// is only a couple of gas, so rule 1 implies it unless a transaction uses
// its whole gas limit, or nearly; then it is what decides, whichever of the
// worker's transactions defer gas.
func TestConflictAwareCapacityCountsDeferredGas(t *testing.T) {
	const queueLimit = uint64(2_000)
	constraints, err := NormalizeConstraints(Constraints{Workers: 1, GasLimit: queueLimit, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	// The first transaction, with a gas limit of 900 that it uses in full, and
	// its validation use 903 of the worker's gas limit. The second, with a gas
	// limit of 1097, fits there exactly: 903 + 1097 = 2000. Its
	// execution and validation then take what it uses plus two gas.
	for _, tc := range []struct {
		name           string
		firstDeferred  uint64
		secondUsed     uint64
		secondDeferred uint64
		wantPlaced     bool
	}{
		{name: "two over, nothing deferred", secondUsed: 1_097},
		{name: "two over, the candidate defers gas", secondUsed: 1_097, secondDeferred: 600},
		{name: "two over, the worker has deferred gas", firstDeferred: 500, secondUsed: 1_097},
		{name: "two over, both", firstDeferred: 500, secondUsed: 1_097, secondDeferred: 600},
		{name: "one over, both", firstDeferred: 500, secondUsed: 1_096, secondDeferred: 600},
		{name: "exact fit, both", firstDeferred: 500, secondUsed: 1_095, secondDeferred: 600, wantPlaced: true},
		{name: "exact fit, nothing deferred", secondUsed: 1_095, wantPlaced: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy, err := NewConflictAwarePolicy(constraints)
			if err != nil {
				t.Fatalf("policy: %v", err)
			}
			first := deferredCand(0, 900, 900, tc.firstDeferred, nil, AccessSet{"a": {}})
			second := deferredCand(1, 1_097, tc.secondUsed, tc.secondDeferred, nil, AccessSet{"b": {}})

			res, err := policy.PushCandidate(first)
			if err != nil || !res.CandidateIncluded {
				t.Fatalf("first candidate: included=%v err=%v", res.CandidateIncluded, err)
			}
			res, err = policy.PushCandidate(second)
			if err != nil {
				t.Fatalf("second candidate: %v", err)
			}
			if tc.wantPlaced {
				if !res.CandidateIncluded {
					t.Fatalf("second candidate was not placed although the worker's gas limit holds it exactly")
				}
				block, _, err := policy.ForceEmitCurrent()
				if err != nil || block == nil {
					t.Fatalf("force emit: block=%v err=%v", block, err)
				}
				requireWorkerGasLimits(t, block, 1)
				return
			}
			if res.CandidateIncluded {
				t.Fatalf("second candidate was placed although the worker's gas limit cannot hold it")
			}
			if res.EmittedBlock == nil {
				t.Fatalf("the full block was not emitted")
			}
			requireWorkerGasLimits(t, res.EmittedBlock, 1)
			if got := len(res.EmittedBlock.Txs); got != 1 {
				t.Fatalf("emitted block holds %d transactions, want 1", got)
			}
		})
	}
}

// A queue whose clock is short, but most of whose gas limit is used by
// deferred gas, is full for a candidate whose gas limit does not fit below what
// is left, and the block is emitted instead of the candidate waiting for room
// that will not come. A candidate whose gas limit fits exactly is placed.
func TestConflictAwareFitsAndMarksQueueFullByGasLimitUsed(t *testing.T) {
	constraints, err := NormalizeConstraints(Constraints{Workers: 1, GasLimit: 1_000, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	for _, tc := range []struct {
		name       string
		gasLimit   uint64
		wantPlaced bool
	}{
		{name: "fits exactly", gasLimit: 497, wantPlaced: true},
		// Its gas limit needs 498 of the 497 left, though the 100 it uses would fit.
		{name: "one gas short", gasLimit: 498},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy, err := NewConflictAwarePolicy(constraints)
			if err != nil {
				t.Fatalf("policy: %v", err)
			}
			// Clock at 103, 400 deferred: 503 of the gas limit used.
			res, err := policy.PushCandidate(deferredCand(0, 500, 500, 400, nil, AccessSet{"a": {}}))
			if err != nil || !res.CandidateIncluded {
				t.Fatalf("first candidate: included=%v err=%v", res.CandidateIncluded, err)
			}
			res, err = policy.PushCandidate(deferredCand(1, tc.gasLimit, 100, 0, nil, AccessSet{"b": {}}))
			if err != nil {
				t.Fatalf("second candidate: %v", err)
			}
			if res.CandidateIncluded != tc.wantPlaced {
				t.Fatalf("second candidate placed=%v, want %v", res.CandidateIncluded, tc.wantPlaced)
			}
			block := res.EmittedBlock
			if tc.wantPlaced {
				if block, _, err = policy.ForceEmitCurrent(); err != nil {
					t.Fatalf("force emit: %v", err)
				}
			}
			if block == nil {
				t.Fatalf("the block was not emitted although its only queue is full")
			}
			requireWorkerGasLimits(t, block, 1)
		})
	}
}

// The mark-full pass asks whether a queue could host the candidate with its
// validation right behind its execution. Here the picked queue cannot, only
// because the validation is bumped off another worker's; the pass finds that
// this queue has room for the candidate otherwise, exactly or with one gas to
// spare, so it is not marked full and the block stays open.
func TestConflictAwareMarkFullAllowsExactFit(t *testing.T) {
	constraints, err := NormalizeConstraints(Constraints{Workers: 2, GasLimit: 1_000, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	for _, third := range []Candidate{
		deferredCand(2, 897, 895, 798, nil, AccessSet{"c": {}}),
		deferredCand(2, 897, 894, 797, nil, AccessSet{"c": {}}),
	} {
		t.Run(fmt.Sprintf("using %d", third.Metadata.GasUsed), func(t *testing.T) {
			policy, err := NewConflictAwarePolicy(constraints)
			if err != nil {
				t.Fatalf("policy: %v", err)
			}
			for _, cand := range []Candidate{
				deferredCand(0, 200, 200, 0, nil, AccessSet{"a": {}}),
				deferredCand(1, 100, 100, 0, nil, AccessSet{"b": {}}),
			} {
				if res, err := policy.PushCandidate(cand); err != nil || !res.CandidateIncluded {
					t.Fatalf("candidate %d: included=%v err=%v", cand.Sequence, res.CandidateIncluded, err)
				}
			}
			res, err := policy.PushCandidate(third)
			if err != nil {
				t.Fatalf("third candidate: %v", err)
			}
			if res.CandidateIncluded || res.EmittedBlock != nil {
				t.Fatalf("third candidate: included=%v emitted=%v, want it deferred with the block left open", res.CandidateIncluded, res.EmittedBlock != nil)
			}
		})
	}
}

// The mark-full pass judges every queue by its own gas limit, not by the picked
// queue's. Here the picked queue, worker 0, has room for the candidate but for
// a bumped validation, and worker 1, one gas fuller, has not: worker 1 alone
// is marked full, so later small candidates go to worker 0.
func TestConflictAwareMarkFullJudgesEachQueue(t *testing.T) {
	constraints, err := NormalizeConstraints(Constraints{Workers: 2, GasLimit: 1_000, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	for _, third := range []Candidate{
		// On worker 1 its gas limit does not fit.
		deferredCand(2, 885, 882, 872, nil, AccessSet{"c": {}}),
		// On worker 1 its gas limit fits, but its tasks and deferred gas do not.
		deferredCand(2, 884, 883, 873, nil, AccessSet{"c": {}}),
	} {
		t.Run(fmt.Sprintf("gas limit %d", third.Tx.Gas()), func(t *testing.T) {
			policy, err := NewConflictAwarePolicy(constraints)
			if err != nil {
				t.Fatalf("policy: %v", err)
			}
			push := func(cand Candidate, wantIncluded bool) {
				t.Helper()
				res, err := policy.PushCandidate(cand)
				if err != nil || res.EmittedBlock != nil || res.CandidateIncluded != wantIncluded {
					t.Fatalf("candidate %d: included=%v emitted=%v err=%v, want included=%v in the open block",
						cand.Sequence, res.CandidateIncluded, res.EmittedBlock != nil, err, wantIncluded)
				}
			}
			push(deferredCand(0, 112, 112, 12, nil, AccessSet{"a": {}}), true)
			push(deferredCand(1, 113, 113, 0, nil, AccessSet{"b": {}}), true)
			push(third, false)
			push(deferredCand(3, 50, 50, 0, nil, AccessSet{"d": {}}), true)
			push(deferredCand(4, 50, 50, 0, nil, AccessSet{"e": {}}), true)
			if policy.queues[0].isFull || !policy.queues[1].isFull {
				t.Fatalf("queues full: %v and %v, want worker 1 only", policy.queues[0].isFull, policy.queues[1].isFull)
			}
			block, _, err := policy.ForceEmitCurrent()
			if err != nil || block == nil {
				t.Fatalf("force emit: block=%v err=%v", block, err)
			}
			requireWorkerGasLimits(t, block, 2)
			for _, tx := range block.Txs {
				if seq := tx.Candidate.Sequence; seq >= 3 && tx.Execute.WorkerID != 0 {
					t.Fatalf("candidate %d on worker %d, want worker 0, the queue left open", seq, tx.Execute.WorkerID)
				}
			}
		})
	}
}

// A candidate free to go anywhere goes to the worker with the most of its gas
// limit left, which is not the worker with the shortest clock once gas is deferred.
// A candidate that has to follow others goes to the worker whose clock is
// furthest along, as before: there it is the position that matters.
func TestConflictAwarePicksQueueByGasLimitUsedOrByClock(t *testing.T) {
	constraints, err := NormalizeConstraints(Constraints{Workers: 2, GasLimit: 1_000, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	policy, err := NewConflictAwarePolicy(constraints)
	if err != nil {
		t.Fatalf("policy: %v", err)
	}
	for _, cand := range []Candidate{
		// Worker 0: clock at 103, 400 deferred, 503 of its gas limit used.
		deferredCand(0, 500, 500, 400, nil, AccessSet{"a": {}}),
		// Worker 1: clock at 303, nothing deferred.
		deferredCand(1, 300, 300, 0, nil, AccessSet{"b": {}}),
		// Independent: worker 1 has more of its gas limit left, worker 0 the
		// shorter clock.
		deferredCand(2, 100, 100, 0, nil, AccessSet{"c": {}}),
		// Reads what both workers wrote. Worker 1's clock, at 406, is the one
		// past both writers; worker 0 is the one with more of its gas limit used.
		deferredCand(3, 100, 100, 0, AccessSet{"a": {}, "b": {}}, AccessSet{"d": {}}),
	} {
		res, err := policy.PushCandidate(cand)
		if err != nil || !res.CandidateIncluded {
			t.Fatalf("candidate %d: included=%v err=%v", cand.Sequence, res.CandidateIncluded, err)
		}
	}
	block, _, err := policy.ForceEmitCurrent()
	if err != nil || block == nil {
		t.Fatalf("force emit: block=%v err=%v", block, err)
	}
	requireWorkerGasLimits(t, block, 2)
	worker := make(map[uint64]int)
	start := make(map[uint64]uint64)
	for _, tx := range block.Txs {
		worker[tx.Candidate.Sequence] = tx.Execute.WorkerID
		start[tx.Candidate.Sequence] = tx.Execute.StartGas
	}
	if worker[0] != 0 || worker[1] != 1 {
		t.Fatalf("setup: candidates 0 and 1 on workers %d and %d, want 0 and 1", worker[0], worker[1])
	}
	if worker[2] != 1 {
		t.Fatalf("independent candidate on worker %d, want worker 1, which has more of its gas limit left", worker[2])
	}
	if worker[3] != 1 || start[3] != 406 {
		t.Fatalf("dependent candidate on worker %d at %d, want worker 1 at 406, past both writers", worker[3], start[3])
	}
}

// A candidate that fits nowhere only because of the gas it defers still marks
// the queues full, so the block is emitted. With a fixed probe it is the probe
// that is tried, and a probe defers nothing.
func TestCrossWorkerMarkFullCountsDeferredGas(t *testing.T) {
	const limit = uint64(100)
	// The worker's clock runs to 95 already, which leaves 5 for deferred gas.
	tasks := []queueEntry{{startGas: 90, endGas: 95}}

	policy := newCrossWorkerPolicy(t, 1, limit)
	for _, task := range tasks {
		policy.queues[0].insertTask(task)
	}
	policy.markFullForCandidate(0, execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 5}, limit)
	if policy.queues[0].isFull {
		t.Fatalf("queue marked full for a candidate whose deferred gas it can hold")
	}
	policy.markFullForCandidate(0, execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 6}, limit)
	if !policy.queues[0].isFull {
		t.Fatalf("queue not marked full for a candidate whose deferred gas it cannot hold")
	}

	probing, err := NewCrossWorkerTunablePolicy(
		Constraints{Workers: 1, GasLimit: limit, LookaheadBatches: 1},
		CrossWorkerTunableConfig{PolicyName: "probe", Exec: ExecMinGap, Val: ValMinGap, MarkFullProbeGas: 5},
	)
	if err != nil {
		t.Fatalf("new policy: %v", err)
	}
	for _, task := range tasks {
		probing.queues[0].insertTask(task)
	}
	probing.markFullForCandidate(0, execRequest{txGasLimit: 10, clockGas: 10, deferredGas: 6}, limit)
	if probing.queues[0].isFull {
		t.Fatalf("queue marked full although the probe, which defers nothing, fits")
	}
}

// The mark-full pass sizes the candidate by what it takes on the clock: a gap
// that holds its clock gas, though not all of its gas, is room for it.
func TestCrossWorkerMarkFullSizesCandidateByClockGas(t *testing.T) {
	const limit = uint64(100)
	policy := newCrossWorkerPolicy(t, 1, limit)
	// [0, 15) is free; above the task a gas limit of 30 does not fit.
	policy.queues[0].insertTask(queueEntry{startGas: 15, endGas: 90})
	policy.markFullForCandidate(0, execRequest{txGasLimit: 30, clockGas: 10, deferredGas: 10}, limit)
	if policy.queues[0].isFull {
		t.Fatalf("queue marked full although its gap holds the candidate's 10 gas of clock")
	}
	policy.markFullForCandidate(0, execRequest{txGasLimit: 30, clockGas: 16, deferredGas: 4}, limit)
	if !policy.queues[0].isFull {
		t.Fatalf("queue not marked full although its gap is one gas short of the candidate's clock gas")
	}
}

// The gas a candidate's execution task defers is charged to the worker that
// runs it, so only there does it limit where the validation task can go.
func TestCrossWorkerPendingDeferredGasIsChargedToTheExecutionWorker(t *testing.T) {
	const limit = uint64(100)
	policy := newCrossWorkerPolicy(t, 2, limit)
	pending := pendingExec{worker: 0, deferredGas: 40}
	if _, _, ok := policy.findValGapFor(&policy.queues[0], pending, 59, limit); !ok {
		t.Fatalf("validation refused below the pending deferred gas on the execution worker")
	}
	if _, _, ok := policy.findValGapFor(&policy.queues[0], pending, 60, limit); ok {
		t.Fatalf("validation placed in the pending deferred gas on the execution worker")
	}
	if start, _, ok := policy.findValGapFor(&policy.queues[1], pending, 99, limit); !ok || start != 99 {
		t.Fatalf("validation on another worker: start=%d ok=%v, want 99 and placed", start, ok)
	}
}

// The gas-weighted dependency chain keeps counting all of a transaction's
// gas, deferred or not, so it stays comparable across policies and captures.
func TestCrossWorkerGasChainCountsDeferredGas(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1_000_000)
	pushIncluded(t, policy, deferredCand(0, 120_000, 100_000, 90_000, nil, AccessSet{"a": {}}), "writer")
	pushIncluded(t, policy, deferredCand(1, 120_000, 100_000, 90_000, AccessSet{"a": {}}, nil), "reader")
	block, _, err := policy.ForceEmitCurrent()
	if err != nil || block == nil {
		t.Fatalf("force emit: block=%v err=%v", block, err)
	}
	if block.LongestChain != 2 || block.LongestGasChain != 200_000 {
		t.Fatalf("longest chain %d with %d gas, want 2 with 200000", block.LongestChain, block.LongestGasChain)
	}
}

// The seal event reports how much of the sealing candidate's gas is deferred.
func TestCrossWorkerSealEventReportsDeferredGas(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 1, 1_000)
	var seals []CrossWorkerDebugEvent
	policy.SetDebugHook(func(ev CrossWorkerDebugEvent) {
		if ev.Kind == CWDebugSeal {
			seals = append(seals, ev)
		}
	})
	pushIncluded(t, policy, deferredCand(0, 500, 500, 0, nil, AccessSet{"a": {}}), "first")
	// The room left on the worker's clock starts at 500, one gas short of
	// fitting a gas limit of 501. The candidate's metadata claims more
	// deferred gas than gas used; the event reports what the policy placed it
	// by.
	res, err := policy.PushCandidate(deferredCand(1, 501, 501, 700, nil, AccessSet{"b": {}}))
	if err != nil || res.EmittedBlock == nil {
		t.Fatalf("second candidate: emitted=%v err=%v, want it to seal the block", res.EmittedBlock != nil, err)
	}
	if len(seals) != 1 {
		t.Fatalf("%d seal events, want 1", len(seals))
	}
	if seals[0].Seq != 1 || seals[0].SchedGas != 501 || seals[0].DeferredGas != 500 {
		t.Fatalf("seal event: seq %d sched gas %d deferred gas %d, want 1, 501 and 500", seals[0].Seq, seals[0].SchedGas, seals[0].DeferredGas)
	}
}

// So do the events for a candidate that is deferred, whichever way.
func TestCrossWorkerDeferEventsReportDeferredGas(t *testing.T) {
	for _, tc := range []struct {
		name         string
		config       CrossWorkerTunableConfig
		cand         Candidate
		reason       string
		wantDeferred uint64
	}{
		{
			// It reads what the first transaction wrote, so it has to start
			// after that one's validation, where its gas limit does not fit.
			// The block stays open: the queue's clock has not reached that floor,
			// so it is not judged full for this candidate.
			// Its metadata claims more deferred gas than gas used.
			name:         "no fit",
			config:       CrossWorkerTunableConfig{Exec: ExecMinGap, Val: ValMinGap},
			cand:         deferredCand(1, 498, 498, 700, AccessSet{"a": {}}, nil),
			reason:       CWReasonNoFitExec,
			wantDeferred: 497,
		},
		{
			name:   "oversized",
			config: CrossWorkerTunableConfig{Exec: ExecMinGap, Val: ValMinGap, DeferOversizedSingleton: true},
			// Metadata that claims more deferred gas than gas used.
			cand:         deferredCand(1, 2_000, 500, 600, nil, AccessSet{"b": {}}),
			reason:       CWReasonOversized,
			wantDeferred: 499,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy, err := NewCrossWorkerTunablePolicy(Constraints{Workers: 1, GasLimit: 1_000, LookaheadBatches: 1}, tc.config)
			if err != nil {
				t.Fatalf("new policy: %v", err)
			}
			var events []CrossWorkerDebugEvent
			policy.SetDebugHook(func(ev CrossWorkerDebugEvent) { events = append(events, ev) })
			pushIncluded(t, policy, deferredCand(0, 500, 500, 0, nil, AccessSet{"a": {}}), "first")
			res, err := policy.PushCandidate(tc.cand)
			if err != nil || res.CandidateIncluded || res.EmittedBlock != nil {
				t.Fatalf("second candidate: included=%v emitted=%v err=%v, want it deferred", res.CandidateIncluded, res.EmittedBlock != nil, err)
			}
			if len(events) != 1 {
				t.Fatalf("%d events, want 1", len(events))
			}
			ev := events[0]
			if ev.Kind != CWDebugDefer || ev.Reason != tc.reason || ev.Seq != 1 || ev.SchedGas != tc.cand.Metadata.GasUsed || ev.DeferredGas != tc.wantDeferred {
				t.Fatalf("event: kind %v reason %q seq %d sched gas %d deferred gas %d, want a %q deferral of candidate 1 with %d and %d",
					ev.Kind, ev.Reason, ev.Seq, ev.SchedGas, ev.DeferredGas, tc.reason, tc.cand.Metadata.GasUsed, tc.wantDeferred)
			}
		})
	}
}

// deferringCapture is a conflict-free stream of transactions that each use
// 100,000 gas, their whole gas limit, and defer 90,000 of it.
func deferringCapture(numBlocks, txsPerBlock int) []CaptureEvent {
	events := buildSyntheticCapture(numBlocks, txsPerBlock, 100_000)
	for i := range events {
		if events[i].Candidate != nil {
			events[i].Candidate.DeferredGas = 90_000
		}
	}
	return events
}

// The per-block metrics separate the work on the workers' clocks from the gas
// that is deferred, and measure speedup and fill each in its own unit.
func TestBlockMetricsSeparateClockAndDeferredGas(t *testing.T) {
	const workers = 2
	constraints, err := NormalizeConstraints(Constraints{Workers: workers, GasLimit: 1_000_000, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	policy, err := NewPolicyByName("cross_worker", constraints)
	if err != nil {
		t.Fatalf("policy: %v", err)
	}
	metrics, summary, err := ReplayCaptureBlockMetrics(deferringCapture(2, 20), policy, constraints, 1000, ReplayOptions{}, 0, false)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	// The summary's packed gas is what the transactions count for against the
	// gas limit, deferred gas included.
	if summary.PackedTxCount != 40 || summary.PackedTotalGas != 40*100_000 {
		t.Fatalf("summary: %d transactions with %d gas, want 40 with 4000000", summary.PackedTxCount, summary.PackedTotalGas)
	}
	if len(metrics) < 2 {
		t.Fatalf("%d blocks, want the stream to fill at least one", len(metrics))
	}
	// Nine of these transactions fit on a worker, in about a tenth of
	// the clock they would take without deferral.
	m := metrics[0]
	if m.TxCount != 9*workers {
		t.Fatalf("first block holds %d transactions, want %d", m.TxCount, 9*workers)
	}
	for _, m := range metrics {
		n := uint64(m.TxCount)
		if m.ExecGas != n*100_000 || m.ClockGas != n*10_000 || m.DeferredGas != n*90_000 {
			t.Fatalf("block %d: exec gas %d, clock gas %d, deferred gas %d for %d transactions", m.Index, m.ExecGas, m.ClockGas, m.DeferredGas, n)
		}
		if m.Makespan == 0 || m.Speedup != float64(m.ClockGas)/float64(m.Makespan) {
			t.Fatalf("block %d: speedup %v, want clock gas %d over makespan %d", m.Index, m.Speedup, m.ClockGas, m.Makespan)
		}
		if m.Speedup > workers {
			t.Fatalf("block %d: speedup %v on %d workers", m.Index, m.Speedup, workers)
		}
		if m.GasLimitSpan > m.GasLimit || m.GasLimitSpan < m.Makespan {
			t.Fatalf("block %d: gas limit span %d, want between the makespan %d and the gas limit %d", m.Index, m.GasLimitSpan, m.Makespan, m.GasLimit)
		}
	}
	if m.Makespan >= 100_000 {
		t.Fatalf("first block's makespan is %d, want under 100000", m.Makespan)
	}
	if m.GasLimitSpan < 900_000 {
		t.Fatalf("first block's gas limit span is %d, want the 900000 its busiest worker's transactions use at least", m.GasLimitSpan)
	}
}

// A block's makespan and work sum are positions on the workers' clocks; its
// gas limit span is the most any one worker uses of its gas limit, clock and
// deferred gas together. The gas-weighted parallelism bound stays in full gas.
func TestBlockMetricUsesEachWorkersClockAndGasLimit(t *testing.T) {
	packed := &PackedBlock{
		GasLimit: 1_000,
		// The worker with the longest clock (1), the worker with the most
		// deferred gas (2) and the worker that uses the most of its gas limit (0)
		// are all different.
		QueueGasUsed:     []uint64{250, 300, 100},
		QueueDeferredGas: []uint64{450, 50, 500},
		LongestChain:     1,
		LongestGasChain:  800,
		Txs: []PackedTx{
			{Candidate: deferredCand(0, 200, 150, 50, nil, nil)},
			{Candidate: deferredCand(1, 900, 800, 500, nil, nil)},
		},
	}
	m := blockMetric(0, &EmittedBlock{Packed: packed}, Constraints{Workers: 3, GasLimit: 1_000})
	if m.Makespan != 300 || m.WorkSum != 650 || m.GasLimitSpan != 700 {
		t.Fatalf("makespan %d, work sum %d, gas limit span %d; want 300, 650 and 700", m.Makespan, m.WorkSum, m.GasLimitSpan)
	}
	if m.ExecGas != 950 || m.ClockGas != 400 || m.DeferredGas != 550 {
		t.Fatalf("exec gas %d, clock gas %d, deferred gas %d; want 950, 400 and 550", m.ExecGas, m.ClockGas, m.DeferredGas)
	}
	if want := 950.0 / 800.0; m.IBPGas != want {
		t.Fatalf("IBPGas %v, want %v", m.IBPGas, want)
	}
	if want := 400.0 / 300.0; m.Speedup != want {
		t.Fatalf("speedup %v, want %v", m.Speedup, want)
	}

	// The last worker's deferred gas counts like any other's.
	packed.QueueGasUsed = []uint64{300, 250, 100}
	packed.QueueDeferredGas = []uint64{50, 0, 500}
	if m := blockMetric(0, &EmittedBlock{Packed: packed}, Constraints{Workers: 3, GasLimit: 1_000}); m.GasLimitSpan != 600 {
		t.Fatalf("gas limit span %d with the last worker the fullest, want 600", m.GasLimitSpan)
	}
}

// The seal probe's free space is what is left of the workers' gas limits, with
// deferred gas counted as used, and it records what the sealing candidate
// defers.
func TestSealProbeCountsDeferredGas(t *testing.T) {
	const workers = 2
	constraints, err := NormalizeConstraints(Constraints{Workers: workers, GasLimit: 1_000_000, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	policy, err := NewPolicyByName("cross_worker", constraints)
	if err != nil {
		t.Fatalf("policy: %v", err)
	}
	// 39 transactions: two full blocks and a last one with uneven workers.
	res, err := ReplaySealProbe(deferringCapture(1, 39), policy, constraints, 1000, ReplayOptions{})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	natural := 0
	for _, rec := range res.Blocks {
		var sumMaxEnd, topFreeSum, topFreeMax uint64
		for w, end := range rec.Packed.QueueGasUsed {
			sumMaxEnd += end
			free := rec.BlockGasLimit - end - rec.Packed.QueueDeferredGas[w]
			topFreeSum += free
			topFreeMax = max(topFreeMax, free)
		}
		if got, want := rec.SchedGas, uint64(rec.TxCount)*100_000; got != want {
			t.Fatalf("block %d: sched gas %d for %d transactions, want %d", rec.Index, got, rec.TxCount, want)
		}
		if rec.SumMaxEnd != sumMaxEnd || rec.TopFreeSum != topFreeSum || rec.TopFreeMax != topFreeMax {
			t.Fatalf("block %d: frontier sum %d, free sum %d, free max %d; want %d, %d and %d",
				rec.Index, rec.SumMaxEnd, rec.TopFreeSum, rec.TopFreeMax, sumMaxEnd, topFreeSum, topFreeMax)
		}
		if rec.Forced || !rec.HasSeal {
			continue
		}
		natural++
		// The block was sealed because no worker could take one more of these
		// transactions, so less than one transaction's gas is free on each.
		if rec.TopFreeMax >= 100_000 {
			t.Fatalf("block %d: %d gas free on a worker of a block sealed for lack of room", rec.Index, rec.TopFreeMax)
		}
		if rec.SealSchedGas != 100_000 || rec.SealDeferredGas != 90_000 || rec.SealQueueGasLimit != 1_000_000 {
			t.Fatalf("block %d: sealing candidate has sched gas %d and deferred gas %d and was tried against %d, want 100000, 90000 and 1000000",
				rec.Index, rec.SealSchedGas, rec.SealDeferredGas, rec.SealQueueGasLimit)
		}
		// Nothing in this stream conflicts, so the sealer was refused for lack
		// of room alone, on every worker.
		if len(rec.SealExecFits) != workers || rec.SealExecFits[0] || rec.SealExecFits[1] {
			t.Fatalf("block %d: sealer fits %v, want it to fit no worker", rec.Index, rec.SealExecFits)
		}
	}
	if natural == 0 {
		t.Fatalf("no block was sealed by a candidate")
	}
}

// One builder call can emit several blocks. Each block's record takes the
// events raised while that block was under construction.
func TestSealEventCut(t *testing.T) {
	at := func(heights ...uint64) []heightEvent {
		events := make([]heightEvent, len(heights))
		for i, h := range heights {
			events[i].height = h
		}
		return events
	}
	for _, tc := range []struct {
		name   string
		events []heightEvent
		height uint64
		want   int
	}{
		{name: "only its own events", events: at(7, 7, 7), height: 7, want: 3},
		{name: "later blocks' events buffered", events: at(7, 7, 8, 8, 9), height: 7, want: 2},
		{name: "none of its own", events: at(8, 9), height: 7, want: 0},
		{name: "nothing buffered", height: 7, want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sealEventCut(tc.events, tc.height); got != tc.want {
				t.Fatalf("cut %d, want %d", got, tc.want)
			}
		})
	}
}

// A block that the builder force-seals is not credited with the deferrals or
// the seal of the blocks it opens next in the same call. Every block's record
// carries the events of its own height.
func TestSealProbeAttributesEventsToTheirBlock(t *testing.T) {
	constraints, err := NormalizeConstraints(Constraints{Workers: 2, GasLimit: 450_000, LookaheadBatches: 1})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	// Probe configurations defer where others seal, so deferrals pile up
	// between forced emissions.
	for _, name := range []string{"cross_worker", "cw_fill21k"} {
		t.Run(name, func(t *testing.T) {
			policy, err := NewPolicyByName(name, constraints)
			if err != nil {
				t.Fatalf("policy: %v", err)
			}
			cw := policy.(*CrossWorkerTunablePolicy)
			// Source batches of transactions of mixed sizes that share keys.
			rng := rand.New(rand.NewPCG(3, 17))
			var events []CaptureEvent
			var seq uint64
			for b := 0; b < 12; b++ {
				height := uint64(1000 + b)
				events = append(events, CaptureEvent{Batch: &BatchHeader{Height: height, SourceTxs: 12}})
				for i := 0; i < 12; i++ {
					gas := 21_000 + rng.Uint64N(280_000)
					events = append(events, CaptureEvent{Candidate: &CandidateRecord{
						Sequence: seq, BatchID: height, GasLimit: gas, SchedulerGas: gas, ReceiptGas: gas,
						DeferredGas: gas * rng.Uint64N(90) / 100,
						SenderHash:  seq + 1,
						ReadKeys:    []uint64{rng.Uint64N(6)},
						WriteKeys:   []uint64{rng.Uint64N(6)},
					}})
					seq++
				}
			}
			res, err := ReplaySealProbe(events, cw, constraints, 1000, ReplayOptions{})
			if err != nil {
				t.Fatalf("replay: %v", err)
			}
			// What the policy raised, by the kind of emission that followed: its
			// own hook is replaced by the probe's, so recount from the records.
			var forced, natural, deferrals int
			for _, rec := range res.Blocks {
				deferrals += rec.DeferEvents
				if rec.Forced {
					forced++
					if rec.HasSeal {
						t.Fatalf("block %d was force-sealed but carries a seal event", rec.Index)
					}
					continue
				}
				natural++
				if !rec.HasSeal {
					t.Fatalf("block %d was sealed by a candidate but carries no seal event", rec.Index)
				}
			}
			// A forced block keeps the deferrals raised against it: they are not
			// pushed on to the block after it. Under the probe configuration
			// candidates are deferred against every block of this stream, so
			// forced blocks with deferrals follow one another.
			if name == "cw_fill21k" {
				run, longest := 0, 0
				for _, rec := range res.Blocks {
					if rec.Forced && rec.DeferEvents > 0 {
						run++
						longest = max(longest, run)
					} else {
						run = 0
					}
				}
				if longest < 3 {
					t.Fatalf("at most %d forced blocks in a row carry deferrals, want at least 3", longest)
				}
			}
			if forced == 0 || natural == 0 || deferrals == 0 {
				t.Fatalf("%d forced blocks, %d sealed blocks, %d deferrals: the stream does not exercise all three", forced, natural, deferrals)
			}
		})
	}
}

// The probe records the limit the sealing candidate was tried against, which
// is wider than the constraints' for an oversized one, and gives no verdict
// for a policy that reports no seal events.
func TestSealProbeRecordsSealerLimit(t *testing.T) {
	stream := func(gasLimits ...uint64) []CaptureEvent {
		events := []CaptureEvent{{Batch: &BatchHeader{Height: 1000, SourceTxs: len(gasLimits)}}}
		for i, gas := range gasLimits {
			seq := uint64(i)
			events = append(events, CaptureEvent{Candidate: &CandidateRecord{
				Sequence: seq, BatchID: 1000, GasLimit: gas, SchedulerGas: gas, ReceiptGas: gas,
				SenderHash: seq + 1, WriteKeys: []uint64{seq + 1},
			}})
		}
		return events
	}
	constraints, err := NormalizeConstraints(Constraints{Workers: 1, GasLimit: 1_000, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	policy, err := NewPolicyByName("cross_worker", constraints)
	if err != nil {
		t.Fatalf("policy: %v", err)
	}
	res, err := ReplaySealProbe(stream(500, 1_400, 500), policy, constraints, 1000, ReplayOptions{})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	first := res.Blocks[0]
	if !first.HasSeal || first.SealGasLimit != 1_400 || first.SealQueueGasLimit != 1_402 {
		t.Fatalf("first block: sealed=%v by gas limit %d tried against %d, want the 1400 candidate against 1402", first.HasSeal, first.SealGasLimit, first.SealQueueGasLimit)
	}

	conflictAware, err := NewPolicyByName("conflict_aware", constraints)
	if err != nil {
		t.Fatalf("policy: %v", err)
	}
	res, err = ReplaySealProbe(stream(600, 600, 600), conflictAware, constraints, 1000, ReplayOptions{})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(res.Blocks) < 2 {
		t.Fatalf("%d blocks, want the stream to fill more than one", len(res.Blocks))
	}
	for _, rec := range res.Blocks {
		if rec.HasSeal || rec.SealExecFits != nil {
			t.Fatalf("block %d: seal=%v fits=%v from a policy that reports no seal events", rec.Index, rec.HasSeal, rec.SealExecFits)
		}
	}
}

// The seal probe's verdict on whether the sealing candidate had room on a
// worker is the policy's: a wide gap on the worker's clock is no room when the
// candidate's deferred gas would lower the worker's gas limit too far, for the
// clock or for a task after the gap.
func TestSealExecFitsCountsDeferredGas(t *testing.T) {
	tx := func(seq, gasLimit, gasUsed, deferredGas, eStart, eEnd, vStart uint64) PackedTx {
		return PackedTx{
			Candidate: deferredCand(seq, gasLimit, gasUsed, deferredGas, nil, nil),
			Execute:   Placement{WorkerID: 0, StartGas: eStart, EndGas: eEnd},
			Validate:  Placement{WorkerID: 0, StartGas: vStart, EndGas: vStart + 1},
		}
	}
	// Worker 0 runs to 404 on its clock with 550 deferred, and has the gap
	// [50, 403) free. Worker 1 is empty in every block.
	deferring := &PackedBlock{GasLimit: 1_000, Txs: []PackedTx{tx(0, 600, 600, 550, 0, 50, 403)}}
	// Worker 0 has [0, 300) free before an execution task whose gas limit
	// leaves five gas of room: 300 + 695 against 1000.
	reserving := &PackedBlock{GasLimit: 1_000, Txs: []PackedTx{tx(0, 695, 10, 0, 300, 310, 311)}}
	// A widened block whose worker 0 is taken from gas 0 to 1002, and one
	// whose worker 0 has [10, 1403) free below a validation above 1000.
	widenedFull := &PackedBlock{GasLimit: 1_452, Txs: []PackedTx{tx(0, 1_450, 1_000, 0, 0, 1_000, 1_001)}}
	widenedOpen := &PackedBlock{GasLimit: 1_452, Txs: []PackedTx{tx(0, 1_450, 10, 0, 0, 10, 1_403)}}
	// Two transactions in validation order, which is not clock order: the
	// free stretches on worker 0 are [50, 100) and [152, 403).
	unsorted := &PackedBlock{GasLimit: 1_000, Txs: []PackedTx{tx(0, 50, 50, 0, 100, 150, 151), tx(1, 50, 50, 0, 0, 50, 403)}}
	// Executions on worker 0, validated on worker 1: one that takes [0, 900),
	// and one that takes [0, 10).
	splitTx := func(eEnd uint64) PackedTx {
		return PackedTx{
			Candidate: deferredCand(0, eEnd, eEnd, 0, nil, nil),
			Execute:   Placement{WorkerID: 0, StartGas: 0, EndGas: eEnd},
			Validate:  Placement{WorkerID: 1, StartGas: 901, EndGas: 902},
		}
	}
	split := &PackedBlock{GasLimit: 1_000, Txs: []PackedTx{splitTx(900)}}
	splitShort := &PackedBlock{GasLimit: 1_000, Txs: []PackedTx{splitTx(10)}}
	// Metadata that claims more deferred gas than gas used: the task was
	// placed as deferring 99.
	overclaiming := &PackedBlock{GasLimit: 1_000, Txs: []PackedTx{tx(0, 100, 100, 500, 0, 1, 2)}}

	for _, tc := range []struct {
		name        string
		packed      *PackedBlock
		gasLimit    uint64
		schedGas    uint64
		deferredGas uint64
		floor       uint64
		want        []bool
	}{
		// 404 + 550 + 46 = 1000.
		{name: "its deferred gas fits exactly", packed: deferring, gasLimit: 100, schedGas: 100, deferredGas: 46, want: []bool{true, true}},
		{name: "one gas too much deferred", packed: deferring, gasLimit: 100, schedGas: 100, deferredGas: 47, want: []bool{false, true}},
		// The 550 deferred lower the worker's limit to 450; in the gap at 50 a
		// gas limit of 400 fits that exactly.
		{name: "its gas limit fits exactly", packed: deferring, gasLimit: 400, schedGas: 100, want: []bool{true, true}},
		{name: "its gas limit is one gas over", packed: deferring, gasLimit: 401, schedGas: 100, want: []bool{false, true}},
		// The gap is 353 wide: enough for the 334 the sealer takes on the
		// clock, not for all 380 of its gas.
		{name: "the gap is sized by clock gas", packed: deferring, gasLimit: 380, schedGas: 380, deferredGas: 46, want: []bool{true, true}},
		// The verdict ignores the sealer's conflict floor.
		{name: "the floor is ignored", packed: deferring, gasLimit: 100, schedGas: 100, floor: 950, want: []bool{true, true}},
		// In the gap the sealer is ahead of the task at 300, for which it may
		// lower the gas limit by five. After that task the sealer's own gas
		// limit of 700 no longer fits.
		{name: "a later task still fits exactly", packed: reserving, gasLimit: 700, schedGas: 100, deferredGas: 5, want: []bool{true, true}},
		{name: "a later task would not fit", packed: reserving, gasLimit: 700, schedGas: 100, deferredGas: 6, want: []bool{false, true}},
		// The sealer is held to its own limit of 1000, not the block's 1452.
		{name: "the sealer keeps its own limit in a widened block", packed: widenedFull, gasLimit: 400, schedGas: 300, want: []bool{false, true}},
		// The end of the clock is held to the block's: 1404 + 10 fits 1452.
		{name: "the end of the clock is held to the widened limit", packed: widenedOpen, gasLimit: 100, schedGas: 100, deferredGas: 10, want: []bool{true, true}},
		// Neither free stretch holds 300, and above 404 a gas limit of 700 does
		// not fit.
		{name: "tasks are taken in clock order", packed: unsorted, gasLimit: 700, schedGas: 300, want: []bool{false, true}},
		// Worker 0 has 100 left above the execution; worker 1 has [0, 901) free.
		{name: "an execution counts on its own worker", packed: split, gasLimit: 500, schedGas: 500, want: []bool{false, true}},
		// Worker 0 has [10, 1000) free; on worker 1 the validation at 901 is in
		// the way of 950 gas.
		{name: "a validation counts on its own worker", packed: splitShort, gasLimit: 950, schedGas: 950, want: []bool{true, false}},
		// At gas 3 the 99 deferred leave the sealer's gas limit of 600 its room.
		{name: "placed tasks defer what they were placed with", packed: overclaiming, gasLimit: 600, schedGas: 600, want: []bool{true, true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &SealBlockRecord{
				SealGasLimit: tc.gasLimit, SealSchedGas: tc.schedGas, SealDeferredGas: tc.deferredGas,
				SealExecFloor: tc.floor, SealQueueGasLimit: 1_000,
			}
			if got := sealExecFits(tc.packed, 2, rec); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("sealer fits %v, want %v", got, tc.want)
			}
		})
	}
}

// The capture stream carries how much of a candidate's gas is deferred, so an
// offline replay lays blocks out as the live builder did.
func TestCaptureRoundTripsDeferredGas(t *testing.T) {
	path := filepath.Join(t.TempDir(), "capture.gob")
	writer, err := NewCaptureWriter(path)
	if err != nil {
		t.Fatalf("new capture writer: %v", err)
	}
	cand := deferredCand(3, 120_000, 100_000, 90_000, nil, AccessSet{"k": {}})
	if err := writer.WriteBatchHeader(1000, 1, 100_000); err != nil {
		t.Fatalf("write batch header: %v", err)
	}
	if err := writer.ObserveCandidate(cand); err != nil {
		t.Fatalf("observe candidate: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close capture: %v", err)
	}

	events, err := ReadCaptureStream(path)
	if err != nil {
		t.Fatalf("read capture: %v", err)
	}
	var rec *CandidateRecord
	for i := range events {
		if events[i].Candidate != nil {
			rec = events[i].Candidate
		}
	}
	if rec == nil {
		t.Fatalf("capture holds no candidate")
	}
	if rec.SchedulerGas != 100_000 || rec.DeferredGas != 90_000 {
		t.Fatalf("captured scheduler gas %d and deferred gas %d, want 100000 and 90000", rec.SchedulerGas, rec.DeferredGas)
	}

	offline := newOfflineCandidate(rec)
	assembler := &offlineAssembler{candidates: map[common.Hash]*offlineCandidate{offline.tx.Hash(): offline}}
	replayed, err := assembler.ObserveCandidate(offline.tx, 1000, rec.Sequence)
	if err != nil {
		t.Fatalf("observe offline candidate: %v", err)
	}
	if got := replayed.Metadata; got.GasUsed != 100_000 || got.DeferredGas != 90_000 {
		t.Fatalf("replayed gas used %d and deferred gas %d, want 100000 and 90000", got.GasUsed, got.DeferredGas)
	}
	if got := replayed.Metadata.ClockGas(replayed.Tx.Gas()); got != 10_000 {
		t.Fatalf("replayed clock gas %d, want 10000", got)
	}
}
