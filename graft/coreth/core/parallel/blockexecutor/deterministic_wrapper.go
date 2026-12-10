package blockexecutor

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// The deterministic scheduler wrapper (paper §5.4) turns the scheduler of an
// optimistic parallel executor into a deterministic one. The base executor
// supplies its scheduler and task handlers through detWrapBase; the wrapper
// owns everything that makes the schedule deterministic:
//
//   - the claim gate: only the worker earliest in gas time, ties broken by
//     worker ID, may claim a task, so claims are serialized in increasing
//     (gas, workerID) order;
//   - the notification log: a finished task never touches scheduler state.
//     Its notification is appended to a lock-free log stamped with the
//     worker's (gas, workerID), and the claimer materializes the notifications
//     visible at its position, in (gas, workerID, seq) order, before asking
//     the base scheduler for a task;
//   - skip-ahead: when the base scheduler has nothing to hand out but
//     notifications are pending at later gas times, the earliest worker jumps
//     to just past the earliest of them once every busy worker has passed it;
//   - termination: the run is done when every worker is idle, nothing is
//     pending, and the base scheduler is drained.
//
//	for {
//	    if !isLeastGasTime(w) { continue }               // claim gate
//	    log.Materialize(scheduler, gasTime[w])           // apply visible notifications
//	    task, stop := scheduler.NextTask()
//	    if stop { return }
//	    if task != nil {
//	        busy[w] = true
//	        handle(task)
//	        log.Append(task, gasTime[w], w)              // task-finish notification
//	        gasTime[w] += bump                            // end-of-task bump
//	        busy[w] = false
//	    } else if g, ok := log.MinPendingGasTime(); ok && allBusyWorkersPast(g) {
//	        gasTime[w] = g + 1                           // skip ahead
//	    }
//	}
//
// Two instantiations exist: wrapped-deterministic (OCC, the scheduler of
// sequential-validate) and wrapped-deterministic-block-stm (BlockSTM). They
// are built to reproduce the schedules of the hand-written deterministic and
// deterministic-block-stm executors exactly, which is why the visibility rule,
// the bump size and the idle policy are configurable rather than fixed.

// detWrapVisibility selects which logged notifications a claim materializes.
type detWrapVisibility uint8

const (
	// detWrapGasStrict materializes notifications stamped at gas < p for a
	// claimer at gas p (the paper's rule, as in deterministic-block-stm). A
	// worker sees its own notification at its next claim through the +1
	// end-of-task bump.
	detWrapGasStrict detWrapVisibility = iota
	// detWrapPositionInclusive materializes notifications stamped at
	// (gas, workerID) <= (p, w) for a claimer at (p, w), as the deterministic
	// executor does. Positions are unique per worker and the gate guarantees
	// every position below the claimer's has finished publishing, so a worker
	// sees its own notification without a bump.
	detWrapPositionInclusive
)

// detWrapIdlePolicy says what a worker that passed the gate does when the base
// scheduler has no task for it.
type detWrapIdlePolicy uint8

const (
	// detWrapIdleSkipAhead skips ahead to the earliest pending notification,
	// or ends the run once all workers are idle and nothing is pending.
	detWrapIdleSkipAhead detWrapIdlePolicy = iota
	// detWrapIdleExit makes the worker exit (paper §5.5, OCC): execution tasks
	// are always available, and a task makes at most one new validation task
	// available, which the finishing worker itself claims next. Exited workers
	// leave the claim gate.
	detWrapIdleExit
)

// detWrapNextKind is the outcome of a claim on the base scheduler.
type detWrapNextKind uint8

const (
	detWrapNone detWrapNextKind = iota // nothing claimable at this position
	detWrapTask                        // a task was claimed
	detWrapFail                        // a deterministic claim failure; the run fails
)

// detWrapBase is the base executor as seen by the wrapper: its scheduler,
// split into the claim side (only ever called by the worker that passed the
// claim gate, so it needs no synchronization) and the task side.
type detWrapBase[T any, N any] interface {
	// materialize applies one logged notification to the scheduler state.
	materialize(n N, gas uint64)
	// nextTask claims a task for workerID at gas p. It must leave the
	// scheduler state unchanged when it returns detWrapNone, except for
	// skipping over entries that can never be claimed.
	nextTask(workerID int, p uint64) (T, detWrapNextKind, error)
	// enabling reports whether materializing the pending notification n could
	// make a task claimable. Skip-ahead targets the earliest enabling
	// notification; jumping to a notification that cannot enable anything
	// would only move the clock.
	enabling(n N) bool
	// drained reports that no task can become available again.
	drained() bool

	// runTask handles a claimed task. It returns the notification to log, if
	// any; the wrapper stamps it with the worker's gas once runTask returns,
	// so everything the task publishes must be published by then.
	runTask(ctx context.Context, workerID int, task T, claimGas uint64, waitNs int64) (N, bool, error)
}

// detWrapEagerBase is optionally implemented by a base executor that lets the
// worker whose task made a follow-up task available start it without passing
// the claim gate. This is an extension of the paper's wrapper, which gates
// every claim, and it is enabled per instantiation (detWrapConfig.eager).
// eagerTask is polled, without claimMu, by a worker waiting to claim at gas
// gas. It is sound only if the base guarantees that (1) the task is assigned
// to this worker by a deterministic rule that a gated claim would follow too,
// and (2) the task's inputs are already final at the worker's position,
// whatever other workers are doing. The base must also keep gated claims from
// handing out a task that was started eagerly.
type detWrapEagerBase[T any] interface {
	eagerTask(workerID int, gas uint64) (T, bool)
}

// detWrapEntry is one logged notification.
type detWrapEntry[N any] struct {
	gas    uint64
	worker int
	seq    uint64 // per-worker append order, for entries at the same (gas, worker)
	n      N
}

func detWrapEntryLess[N any](a, b *detWrapEntry[N]) bool {
	if a.gas != b.gas {
		return a.gas < b.gas
	}
	if a.worker != b.worker {
		return a.worker < b.worker
	}
	return a.seq < b.seq
}

type detWrapLogNode[N any] struct {
	e    detWrapEntry[N]
	next *detWrapLogNode[N]
}

// detWrapLog is the notification log: a lock-free multi-producer stack that
// finishing workers push onto, plus a min-heap private to the claimer (the
// gate serializes claimers) that orders the drained entries by
// (gas, worker, seq). Entries are popped exactly once: claim positions never
// decrease, so a materialized notification never has to be undone.
type detWrapLog[N any] struct {
	head atomic.Pointer[detWrapLogNode[N]]
	heap []detWrapEntry[N]
}

func (l *detWrapLog[N]) push(e detWrapEntry[N]) {
	n := &detWrapLogNode[N]{e: e}
	for {
		old := l.head.Load()
		n.next = old
		if l.head.CompareAndSwap(old, n) {
			return
		}
	}
}

// drain moves every pushed entry into the heap. Claimer only.
func (l *detWrapLog[N]) drain() {
	for n := l.head.Swap(nil); n != nil; n = n.next {
		l.heap = append(l.heap, n.e)
		for i := len(l.heap) - 1; i > 0; {
			parent := (i - 1) / 2
			if !detWrapEntryLess(&l.heap[i], &l.heap[parent]) {
				break
			}
			l.heap[parent], l.heap[i] = l.heap[i], l.heap[parent]
			i = parent
		}
	}
}

// pop removes the heap minimum. Claimer only; the heap must be non-empty.
func (l *detWrapLog[N]) pop() detWrapEntry[N] {
	top := l.heap[0]
	last := len(l.heap) - 1
	l.heap[0] = l.heap[last]
	var zero detWrapEntry[N]
	l.heap[last] = zero
	l.heap = l.heap[:last]
	for i := 0; ; {
		left, right := 2*i+1, 2*i+2
		smallest := i
		if left < last && detWrapEntryLess(&l.heap[left], &l.heap[smallest]) {
			smallest = left
		}
		if right < last && detWrapEntryLess(&l.heap[right], &l.heap[smallest]) {
			smallest = right
		}
		if smallest == i {
			break
		}
		l.heap[i], l.heap[smallest] = l.heap[smallest], l.heap[i]
		i = smallest
	}
	return top
}

// empty reports whether no entry is buffered or pushed. Claimer only.
func (l *detWrapLog[N]) empty() bool {
	return len(l.heap) == 0 && l.head.Load() == nil
}

// detWrapConfig configures a detWrapper for one base executor.
type detWrapConfig struct {
	name       string // prefix for errors
	workers    int
	visibility detWrapVisibility
	idle       detWrapIdlePolicy
	// bump is the end-of-task gas bump the wrapper applies after logging a
	// task's notification. Executors that bump inside the task (the OCC
	// commit does) set 0.
	bump uint64
	// eager enables the base's detWrapEagerBase hook.
	eager bool
}

// detWrapper runs the workers of one block execution.
type detWrapper[T any, N any] struct {
	cfg   detWrapConfig
	core  *executorCore
	base  detWrapBase[T, N]
	eager detWrapEagerBase[T] // non-nil iff cfg.eager

	// claimMu is never waited on: the gate admits one claimer at a time, so a
	// failed TryLock means two workers passed the gate together, which is a
	// gate or clock-ordering bug, and the claim panics instead of silently
	// serializing. A successful TryLock/Unlock pair also orders the claim-side
	// state between consecutive claimers.
	claimMu sync.Mutex
	log     detWrapLog[N]

	// tracer, when non-nil, receives a fast-forward row per skip-ahead.
	tracer *taskTracer

	stop    atomic.Bool
	done    atomic.Bool
	runErr  atomic.Pointer[error]
	idle    []atomic.Bool
	exited  []atomic.Bool
	seq     []uint64 // per-worker, touched only by its worker
	workerN atomic.Int64
	spinN   atomic.Int64
}

func newDetWrapper[T any, N any](cfg detWrapConfig, core *executorCore, base detWrapBase[T, N]) *detWrapper[T, N] {
	w := &detWrapper[T, N]{
		cfg:    cfg,
		core:   core,
		base:   base,
		idle:   make([]atomic.Bool, cfg.workers),
		exited: make([]atomic.Bool, cfg.workers),
		seq:    make([]uint64, cfg.workers),
	}
	for i := range w.idle {
		w.idle[i].Store(true)
	}
	if cfg.eager {
		eager, ok := base.(detWrapEagerBase[T])
		if !ok {
			panic(fmt.Sprintf("%s: eager follow-ups enabled but %T does not provide them", cfg.name, base))
		}
		w.eager = eager
	}
	return w
}

// detWrapStats are the wrapper's run-wide metrics.
type detWrapStats struct {
	totalWorkerRunTime time.Duration
	totalSpinWaitTime  time.Duration
	// done reports whether the run ended through the termination check
	// (skip-ahead policy only).
	done bool
}

// run executes the block and returns once every worker has exited. It returns
// the first error any worker hit.
func (w *detWrapper[T, N]) run(ctx context.Context) (detWrapStats, error) {
	var wg sync.WaitGroup
	wg.Add(w.cfg.workers)
	for i := 0; i < w.cfg.workers; i++ {
		go w.worker(ctx, i, &wg)
	}
	wg.Wait()
	stats := detWrapStats{
		totalWorkerRunTime: time.Duration(w.workerN.Load()),
		totalSpinWaitTime:  time.Duration(w.spinN.Load()),
		done:               w.done.Load(),
	}
	if err := w.runErr.Load(); err != nil {
		return stats, *err
	}
	return stats, nil
}

func (w *detWrapper[T, N]) storeErr(err error) {
	if err == nil {
		return
	}
	errCopy := err
	w.runErr.CompareAndSwap(nil, &errCopy)
	w.stop.Store(true)
}

func (w *detWrapper[T, N]) worker(ctx context.Context, id int, wg *sync.WaitGroup) {
	start := time.Now()
	var spinNanos int64
	defer wg.Done()
	defer func() {
		if r := recover(); r != nil {
			w.storeErr(fmt.Errorf("%s: worker %d panicked: %v", w.cfg.name, id, r))
		}
		// Idle before exited, so that peers' gate and quiescence checks never
		// see a departed worker as busy.
		w.idle[id].Store(true)
		w.exited[id].Store(true)
		w.workerN.Add(int64(time.Since(start)))
		w.spinN.Add(spinNanos)
	}()
	workerCtx := WithWorkerID(ctx, id)
	for {
		// acquire does no transaction work: all of it is waiting for, or
		// racing to, the claim gate.
		spinStart := time.Now()
		task, claimGas, ok, err := w.acquire(ctx, id)
		waitNs := int64(time.Since(spinStart))
		spinNanos += waitNs
		if err != nil {
			w.storeErr(err)
			return
		}
		if !ok {
			return
		}
		n, hasNote, err := w.base.runTask(workerCtx, id, task, claimGas, waitNs)
		if err != nil {
			w.storeErr(err)
			return
		}
		// Task-end order: the task's publications (inside runTask), its
		// notification, the end-of-task bump, then the idle flag strictly
		// last. A notification is stamped with the worker's position at the
		// push, and the position moves past the stamp only afterwards (at the
		// bump, or when the worker's next task starts), so any claimer the
		// gate admits past the stamp finds the notification.
		if hasNote {
			gas, err := w.core.workerGasConsumed(id)
			if err != nil {
				w.storeErr(err)
				return
			}
			w.log.push(detWrapEntry[N]{gas: gas, worker: id, seq: w.seq[id], n: n})
			w.seq[id]++
		}
		if w.cfg.bump > 0 {
			if err := w.core.AddTopLevelGas(id, w.cfg.bump); err != nil {
				w.storeErr(err)
				return
			}
		}
		w.idle[id].Store(true)
	}
}

// visible reports whether a claimer at (p, id) materializes e.
func (w *detWrapper[T, N]) visible(e *detWrapEntry[N], p uint64, id int) bool {
	if e.gas < p {
		return true
	}
	return w.cfg.visibility == detWrapPositionInclusive && e.gas == p && e.worker <= id
}

// materializeLocked feeds every notification visible at (p, id) to the base
// scheduler in (gas, worker, seq) order. claimMu only.
func (w *detWrapper[T, N]) materializeLocked(p uint64, id int) {
	w.log.drain()
	for len(w.log.heap) > 0 && w.visible(&w.log.heap[0], p, id) {
		e := w.log.pop()
		w.base.materialize(e.n, e.gas)
	}
}

// minEnablingPendingLocked returns the earliest gas among pending
// notifications that could make a task claimable. claimMu only. Every pending
// entry is invisible at the current claim, so it is at or above the
// claimer's gas.
func (w *detWrapper[T, N]) minEnablingPendingLocked() (uint64, bool) {
	w.log.drain()
	if len(w.log.heap) == 0 {
		return 0, false
	}
	if w.base.enabling(w.log.heap[0].n) {
		return w.log.heap[0].gas, true
	}
	minGas, found := uint64(0), false
	for i := 1; i < len(w.log.heap); i++ {
		e := &w.log.heap[i]
		if (!found || e.gas < minGas) && w.base.enabling(e.n) {
			minGas, found = e.gas, true
		}
	}
	return minGas, found
}

// acquire spins until the worker passes the claim gate and then makes one
// claim decision per pass. It returns ok=false when the worker should exit.
//
// The skip-ahead and termination branches read state stamped at or above the
// claimer's position, which a worker may still be publishing. A single
// observation therefore races a peer's retirement: the peer can push its
// notification and go idle between this worker's claim and its idle check.
// Once the condition is observed, though, nothing new can appear below the
// relevant bound (idle workers cannot start work while this worker is
// earliest, and busy workers only publish above their live clocks), so the
// worker acts only when a second claim under the held condition reproduces
// the same view. armedFF and armedQuiescent carry the previous pass's
// observation; any other outcome disarms them.
func (w *detWrapper[T, N]) acquire(ctx context.Context, id int) (T, uint64, bool, error) {
	var zero T
	const unarmed = ^uint64(0)
	armedFF := unarmed
	armedQuiescent := false
	for {
		if w.stop.Load() || w.done.Load() {
			return zero, 0, false, nil
		}
		if err := ctx.Err(); err != nil {
			return zero, 0, false, err
		}
		p, err := w.core.workerGasConsumed(id)
		if err != nil {
			return zero, 0, false, err
		}
		if w.eager != nil {
			if task, ok := w.eager.eagerTask(id, p); ok {
				w.idle[id].Store(false)
				return task, p, true, nil
			}
		}
		least, err := w.isLeastGasWorker(id, p)
		if err != nil {
			return zero, 0, false, err
		}
		if !least {
			armedFF, armedQuiescent = unarmed, false
			runtime.Gosched()
			continue
		}

		c := w.claim(id, p)
		switch c.kind {
		case detWrapTask:
			return c.task, p, true, nil
		case detWrapFail:
			return zero, 0, false, c.err
		}
		if w.cfg.idle == detWrapIdleExit {
			return zero, 0, false, nil
		}
		gMin, hasPending, drained := c.minPending, c.hasPending, c.drained

		if hasPending {
			// Work exists only at or above p. Jump once no other worker can
			// publish below the target: busy workers must have passed it, and
			// idle workers are frozen while this worker is earliest.
			armedQuiescent = false
			ok, err := w.othersPastOrIdle(id, gMin)
			if err != nil {
				return zero, 0, false, err
			}
			if !ok {
				armedFF = unarmed
				runtime.Gosched()
				continue
			}
			if armedFF != gMin {
				armedFF = gMin
				continue
			}
			delta := gMin + 1 - p
			if err := w.core.AddTopLevelGas(id, delta); err != nil {
				return zero, 0, false, err
			}
			// Budget-neutral: the jump is scheduler time, not gas anyone used.
			if err := w.core.gasAdmission.RefundGas(id, delta); err != nil {
				return zero, 0, false, err
			}
			if w.tracer != nil {
				now := w.tracer.rel()
				w.tracer.add(id, TaskTrace{
					Kind:     TaskTraceKindFastForward,
					TxIndex:  -1,
					ClaimGas: p,
					EndGas:   gMin + 1,
					StartNs:  now,
					EndNs:    now,
					Flag:     TaskTraceFlagFF,
				})
			}
			armedFF = unarmed
			continue
		}

		// Nothing pending: once every other worker is idle (confirmed by a
		// second pass), the view is final.
		armedFF = unarmed
		allIdle, err := w.othersPastOrIdle(id, ^uint64(0))
		if err != nil {
			return zero, 0, false, err
		}
		if !allIdle {
			armedQuiescent = false
			runtime.Gosched()
			continue
		}
		if !armedQuiescent {
			armedQuiescent = true
			continue
		}
		if drained {
			w.done.Store(true)
			return zero, 0, false, nil
		}
		return zero, 0, false, fmt.Errorf("%s: scheduler stuck with no pending work and no active tasks", w.cfg.name)
	}
}

// detWrapClaim is the outcome of one pass through the claim critical section.
type detWrapClaim[T any] struct {
	kind detWrapNextKind
	task T
	err  error
	// For detWrapNone under the skip-ahead policy: the earliest enabling
	// pending notification, or, if there is none, whether the base scheduler
	// is drained with nothing pending at all.
	minPending uint64
	hasPending bool
	drained    bool
}

// claim materializes the notifications visible to worker id at gas p and
// claims from the base scheduler. The caller must have passed the claim gate.
func (w *detWrapper[T, N]) claim(id int, p uint64) detWrapClaim[T] {
	if !w.claimMu.TryLock() {
		panic(fmt.Sprintf("%s: concurrent claim detected — the claim gate must serialize claims", w.cfg.name))
	}
	defer w.claimMu.Unlock()
	w.materializeLocked(p, id)
	task, kind, err := w.base.nextTask(id, p)
	c := detWrapClaim[T]{kind: kind, task: task, err: err}
	switch {
	case kind == detWrapTask:
		w.idle[id].Store(false)
	case kind == detWrapNone && w.cfg.idle == detWrapIdleSkipAhead:
		c.minPending, c.hasPending = w.minEnablingPendingLocked()
		if !c.hasPending {
			c.drained = w.log.empty() && w.base.drained()
		}
	}
	return c
}

// isLeastGasWorker reports whether worker id at gas selfGas is earliest in gas
// time among workers that have not exited, ties broken toward the lower ID.
func (w *detWrapper[T, N]) isLeastGasWorker(id int, selfGas uint64) (bool, error) {
	for other := 0; other < w.cfg.workers; other++ {
		if other == id || w.exited[other].Load() {
			continue
		}
		otherGas, err := w.core.workerGasConsumed(other)
		if err != nil {
			return false, err
		}
		if otherGas < selfGas || (otherGas == selfGas && other < id) {
			return false, nil
		}
	}
	return true, nil
}

// othersPastOrIdle reports whether every other worker that has not exited
// either has a clock above gMin or is idle. The clock is read before the idle
// flag: a worker observed idle has finished all its publications.
func (w *detWrapper[T, N]) othersPastOrIdle(id int, gMin uint64) (bool, error) {
	for other := 0; other < w.cfg.workers; other++ {
		if other == id || w.exited[other].Load() {
			continue
		}
		otherGas, err := w.core.workerGasConsumed(other)
		if err != nil {
			return false, err
		}
		if otherGas > gMin {
			continue
		}
		if !w.idle[other].Load() {
			return false, nil
		}
	}
	return true, nil
}
