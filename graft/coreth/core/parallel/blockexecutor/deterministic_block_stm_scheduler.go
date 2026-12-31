package blockexecutor

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
)

// The deterministic BlockSTM scheduler of Rota-BlockSTM (paper §5.5,
// Instantiating OCC and BlockSTM) materializes BlockSTM's task machinery as
// gas-stamped state read through a cutoff. Every piece of state a claim
// consults is either:
//
//   - CLAIM-SIDE: mutated only while holding claimMu during a claim. Claims
//     are serialized by the least-gas gate, so this state needs no stamps —
//     each claimer sees all prior claimers' updates.
//   - TASK-SIDE: published at task end as gas-stamped facts (slot
//     transitions, cursor rewinds, publish-log entries). A claimer at gas p
//     consumes exactly the facts stamped < p and ignores the rest; the gate
//     guarantees everything below p has wall-landed (availability) and the
//     filter guarantees nothing above p can leak in (determinism).
//
// The mandated task-side store order is: MVCC entries -> stamped slot ->
// cursor rewinds -> end-of-task clock bump -> idle flag (executor-side,
// strictly last).

// detTxStatus is the per-transaction lifecycle state. The zero value is the
// fresh, never-executed Ready state so a zeroed slot word is valid.
type detTxStatus uint8

const (
	detStatusReady     detTxStatus = iota // fresh, never executed
	detStatusExecuting                    // claimed for execution (claim-side)
	detStatusExecuted                     // published; validatable
	detStatusReadyA                       // aborted by validation; re-executable
	detStatusBlocked                      // attempt read an estimate; waiting for the blocker
	detStatusReadyW                       // woken from Blocked; re-executable
)

// Slot packing: status(4) | incarnation(16) | stamp(44). A single atomic
// word so (status, incarnation, stamp) always publish together — a torn pair
// would let a claimer combine a new status with an old stamp.
const (
	detSlotStampBits       = 44
	detSlotIncarnationBits = 16
	detSlotStampMask       = (uint64(1) << detSlotStampBits) - 1
	detSlotIncarnationMask = (uint64(1) << detSlotIncarnationBits) - 1
)

func packDetSlot(status detTxStatus, incarnation uint32, stamp uint64) uint64 {
	if stamp > detSlotStampMask {
		panic(fmt.Sprintf("det-block-stm: gas stamp %d exceeds slot packing range", stamp))
	}
	if uint64(incarnation) > detSlotIncarnationMask {
		panic(fmt.Sprintf("det-block-stm: incarnation %d exceeds slot packing range", incarnation))
	}
	return uint64(status)<<(detSlotStampBits+detSlotIncarnationBits) |
		uint64(incarnation)<<detSlotStampBits |
		stamp
}

func unpackDetSlot(word uint64) (detTxStatus, uint32, uint64) {
	return detTxStatus(word >> (detSlotStampBits + detSlotIncarnationBits)),
		uint32((word >> detSlotStampBits) & detSlotIncarnationMask),
		word & detSlotStampMask
}

// detTxEntry is one transaction's scheduler slot.
//
// slot is written by exactly one goroutine at any moment: the claiming
// worker (Ready* -> Executing, under claimMu), the owning worker
// (Executing -> Executed/Blocked), the waker (Blocked -> ReadyW, guarded by
// the registration handshake under mu), or an aborting validator
// (Executed -> ReadyA, under mu). Readers interpret it through
// effectiveStatusAt.
type detTxEntry struct {
	mu   sync.Mutex
	slot atomic.Uint64
	// publishLog holds the gas stamps of this transaction's Record calls,
	// append-only, guarded by mu. It is what makes the dependency wake stamp
	// reconstructible at any later wall time: the publish a blocked reader
	// waits for is the first log entry at or above the reader's cutoff, even
	// if the blocker has since aborted again.
	publishLog []uint64
	// dependents maps a blocked transaction to the gas at which its blocked
	// attempt ended (registeredAtGas). Guarded by mu.
	dependents map[int]uint64
}

// detCursorRewind is a task-side cursor event. A sweep rewind lowers the
// cursor base to idx (revalidate idx and everything after); a point rewind
// enqueues exactly idx.
type detCursorRewind struct {
	stamp uint64
	idx   int
	point bool
}

// detRewindNode is one pushed rewind in the lock-free MPSC handoff list.
type detRewindNode struct {
	e    detCursorRewind
	next *detRewindNode
}

// detRewindLog buffers task-side rewinds with a lock-free multi-producer
// change log and a claimer-private min-heap:
//
//   - Producers (publish, wake, abort paths — concurrent) push with a single
//     CAS onto the append-only change-log head. No mutex anywhere on the
//     publish path.
//   - The single consumer (the claimer, serialized by claimMu) swaps the
//     whole log out at claim time and routes each entry by visibility:
//     entries stamped < p join the take set directly — they never pay heap
//     maintenance — and only invisible (>= p) entries are buffered in the
//     private min-heap. The heap is touched only under claimMu, so it needs
//     no lock.
//
// Claim positions are non-decreasing and claims are serialized, so a taken
// entry never needs replaying; minStampLocked is an O(1) peek after a
// drain. The CAS push publishes (release) and the Swap drain acquires, so
// every entry pushed before a producer's end-of-task clock bump is visible
// to any claimer admitted past that bump.
type detRewindLog struct {
	head atomic.Pointer[detRewindNode]
	heap []detCursorRewind // claimer-private min-heap by stamp (claimMu);
	// holds only entries that were invisible at their drain time
}

func (l *detRewindLog) append(stamp uint64, idx int, point bool) {
	n := &detRewindNode{e: detCursorRewind{stamp: stamp, idx: idx, point: point}}
	for {
		old := l.head.Load()
		n.next = old
		if l.head.CompareAndSwap(old, n) {
			return
		}
	}
}

// drainLocked folds every pushed entry into the private heap. claimMu only.
func (l *detRewindLog) drainLocked() {
	for n := l.head.Swap(nil); n != nil; n = n.next {
		l.heap = append(l.heap, n.e)
		// Sift up.
		for i := len(l.heap) - 1; i > 0; {
			parent := (i - 1) / 2
			if l.heap[parent].stamp <= l.heap[i].stamp {
				break
			}
			l.heap[parent], l.heap[i] = l.heap[i], l.heap[parent]
			i = parent
		}
	}
}

// takeBelowLocked removes and returns every entry with stamp < p: first the
// visible prefix of the heap, then the freshly-pushed change-log entries,
// routed by visibility — a fresh entry stamped < p joins the return set
// directly and never pays heap maintenance; only invisible (>= p) entries
// are buffered. The returned order is arbitrary; consumers fold the entries
// through commutative operations (point -> pending insert, sweep -> min on
// the frontier), so no ordering or tie-break rule is needed. claimMu only.
func (l *detRewindLog) takeBelowLocked(p uint64) []detCursorRewind {
	var taken []detCursorRewind
	for len(l.heap) > 0 && l.heap[0].stamp < p {
		taken = append(taken, l.heap[0])
		last := len(l.heap) - 1
		l.heap[0] = l.heap[last]
		l.heap = l.heap[:last]
		// Sift down.
		for i := 0; ; {
			left, right := 2*i+1, 2*i+2
			smallest := i
			if left < last && l.heap[left].stamp < l.heap[smallest].stamp {
				smallest = left
			}
			if right < last && l.heap[right].stamp < l.heap[smallest].stamp {
				smallest = right
			}
			if smallest == i {
				break
			}
			l.heap[i], l.heap[smallest] = l.heap[smallest], l.heap[i]
			i = smallest
		}
	}
	for n := l.head.Swap(nil); n != nil; n = n.next {
		if n.e.stamp < p {
			taken = append(taken, n.e)
			continue
		}
		l.heap = append(l.heap, n.e)
		// Sift up.
		for i := len(l.heap) - 1; i > 0; {
			parent := (i - 1) / 2
			if l.heap[parent].stamp <= l.heap[i].stamp {
				break
			}
			l.heap[parent], l.heap[i] = l.heap[i], l.heap[parent]
			i = parent
		}
	}
	return taken
}

// minStampLocked reports the smallest buffered stamp. claimMu only.
func (l *detRewindLog) minStampLocked() (uint64, bool) {
	l.drainLocked()
	if len(l.heap) == 0 {
		return 0, false
	}
	return l.heap[0].stamp, true
}

// detIntSet is a small sorted set of transaction indexes (claim-side).
type detIntSet struct {
	items []int
}

func (s *detIntSet) insert(v int) {
	idx := sort.SearchInts(s.items, v)
	if idx < len(s.items) && s.items[idx] == v {
		return
	}
	s.items = append(s.items, 0)
	copy(s.items[idx+1:], s.items[idx:])
	s.items[idx] = v
}

func (s *detIntSet) min() (int, bool) {
	if len(s.items) == 0 {
		return 0, false
	}
	return s.items[0], true
}

func (s *detIntSet) remove(v int) {
	idx := sort.SearchInts(s.items, v)
	if idx < len(s.items) && s.items[idx] == v {
		s.items = append(s.items[:idx], s.items[idx+1:]...)
	}
}

func (s *detIntSet) empty() bool { return len(s.items) == 0 }

type detClaimKind uint8

const (
	// detClaimNone: nothing is eligible below the claimer's position. The
	// claim result carries the pending-stamp information the executor's
	// fast-forward and done logic needs.
	detClaimNone detClaimKind = iota
	detClaimExecute
	detClaimValidate
	// detClaimAdmissionFail: the next execution candidate's gas limit
	// exceeds the claiming worker's remaining budget — a deterministic
	// invalid-block error. Worker-budget exhaustion invalidates the block; a
	// transaction exhausting its own gas limit is a normal failed receipt.
	detClaimAdmissionFail
)

type detClaim struct {
	kind        detClaimKind
	txIndex     int
	incarnation uint32

	// Populated for detClaimNone:
	hasPending      bool
	minPendingStamp uint64
	// drained: cursors exhausted, no pending rewinds at any stamp, and every
	// transaction's live status is Executed. Combined with all-workers-idle
	// (executor-side) this is the derived done predicate.
	drained bool
}

// detBlockSTMScheduler holds the claim-side cursor state and the per-tx
// task-side slots.
type detBlockSTMScheduler struct {
	txCount int
	entries []detTxEntry

	execRewinds detRewindLog
	valRewinds  detRewindLog

	// claimMu is intentionally acquired with TryLock and never waited on:
	// the least-gas gate is the one serializer of claims, so the lock must
	// always be free when a claimer arrives. A failed TryLock therefore
	// means two workers passed the gate concurrently — a gate or
	// clock-ordering bug — and claim panics loudly instead of silently
	// serializing (which would mask the bug as a schedule fork). The
	// successful TryLock/Unlock pair still gives successive claimers a
	// local happens-before edge for the plain claim-side fields below,
	// independent of the executor's clock atomics.
	claimMu sync.Mutex

	// Cursor pairs, one per task kind. The base is a resumable scan
	// frontier: the scan advances it permanently — past ineligible indexes
	// and past the returned candidate (+1) — so a claim never restarts an
	// already-scanned segment; a sweep rewind lowers it to re-cover the
	// segment above the rewound index. The pending set tracks point rewinds
	// strictly BELOW the base (re-runs of already-passed indexes); points at
	// or above the base are dropped, and any pending entry found at or above
	// the base at peek time is pruned in batch — the frontier scan covers
	// those indexes when it reaches them.
	execBase    int       // next fresh transaction to issue
	execPending detIntSet // re-execution/wake points below execBase
	valBase     int       // validation scan frontier
	valPending  detIntSet // re-validation points below valBase

	// executedCount tracks how many transactions' LIVE status is Executed:
	// +1 on every publication, -1 on every abort. drainedLocked compares it
	// against txCount instead of scanning all n slots. It is the one
	// deliberately unfiltered (live) datum in the done predicate, exactly as
	// the slot scan it replaces; the executor's freeze-then-reconfirm
	// quiescence protocol guards its races.
	executedCount atomic.Int64

	// Test-only observation hooks (nil in production). onValidateClaim runs
	// under claimMu when a validation claim is issued; onAbort runs inside
	// tryAbort's critical section on a successful abort. They let tests
	// assert full schedule determinism (validation assignment and estimate
	// events) without changing any production behavior.
	onValidateClaim func(txIndex int, incarnation uint32, position uint64)
	onAbort         func(txIndex int, incarnation uint32, cutoff uint64)
	onBlocked       func(txIndex int, blocker int)
	onWake          func(txIndex int, wake uint64)
}

func newDetBlockSTMScheduler(txCount int) *detBlockSTMScheduler {
	return &detBlockSTMScheduler{
		txCount: txCount,
		entries: make([]detTxEntry, txCount),
	}
}

// effectiveStatusAt interprets a slot word through the claimer's cutoff: a
// transition stamped at or above p is invisible and reads as its source
// state. At most one eligibility-relevant transition per tx can be invisible
// at any claim position (claims are non-decreasing and each lifecycle step
// is only claimable once its predecessor's stamp is visible), so one
// (status, incarnation, stamp) triple suffices; the Blocked->ReadyW pair can
// both be invisible, but both reconstruct to an ineligible state.
func (s *detBlockSTMScheduler) effectiveStatusAt(p uint64, txIndex int) (detTxStatus, uint32) {
	status, inc, stamp := unpackDetSlot(s.entries[txIndex].slot.Load())
	switch status {
	case detStatusReady, detStatusExecuting:
		// Fresh state and claim-side transitions are always current.
		return status, inc
	case detStatusExecuted:
		if stamp < p {
			return detStatusExecuted, inc
		}
		return detStatusExecuting, inc
	case detStatusReadyA:
		if stamp < p {
			return detStatusReadyA, inc
		}
		// Invisible abort: the previous incarnation still reads as Executed.
		return detStatusExecuted, inc - 1
	case detStatusBlocked:
		if stamp < p {
			return detStatusBlocked, inc
		}
		return detStatusExecuting, inc
	case detStatusReadyW:
		if stamp < p {
			return detStatusReadyW, inc
		}
		// Invisible wake: still blocked; ineligible either way.
		return detStatusBlocked, inc
	default:
		panic(fmt.Sprintf("det-block-stm: unknown status %d", status))
	}
}

// claim makes one claim decision for a worker positioned at gas p. Must only
// be called while the worker satisfies the least-gas gate. canAfford reports
// whether the worker's remaining budget covers an execution candidate's gas
// limit.
func (s *detBlockSTMScheduler) claim(p uint64, canAfford func(txIndex int) bool) detClaim {
	if !s.claimMu.TryLock() {
		panic("det-block-stm: concurrent claim detected — the least-gas gate must serialize claims; a failed try-lock indicates a gate or clock-ordering bug")
	}
	defer s.claimMu.Unlock()

	s.absorbLocked(p)

	// Validation preference, gated by the paper rule: validating an index
	// that has not been issued for execution is pointless, so validation
	// wins only below the fresh-execution frontier. A candidate at or above
	// the frontier is left unconsumed for a later claim.
	if v, fromFrontier, ok := s.peekValidationCandidateLocked(p); ok && v < s.execBase {
		if fromFrontier {
			// Resume the scan past the consumed candidate on the next claim.
			s.valBase = v + 1
		} else {
			s.valPending.remove(v)
		}
		status, inc := s.effectiveStatusAt(p, v)
		if status != detStatusExecuted {
			panic(fmt.Sprintf("det-block-stm: validation candidate %d in status %d", v, status))
		}
		if s.onValidateClaim != nil {
			s.onValidateClaim(v, inc, p)
		}
		return detClaim{kind: detClaimValidate, txIndex: v, incarnation: inc}
	}

	// Execution: absorbed re-executions first (they are always below the
	// fresh frontier), then the fresh cursor.
	for {
		t, fromPending, ok := s.nextExecutionCandidateLocked()
		if !ok {
			break
		}
		status, inc := s.effectiveStatusAt(p, t)
		if !fromPending {
			// A fresh index is issued exactly once and must still be in its
			// initial state.
			if status != detStatusReady {
				panic(fmt.Sprintf("det-block-stm: fresh tx %d in status %d", t, status))
			}
		} else if status != detStatusReadyA && status != detStatusReadyW {
			// A pending entry can be stale (the tx moved on through a later
			// cycle whose enabling rewind was consumed). Later rewinds cover
			// it; skip deterministically.
			s.consumeExecutionCandidateLocked(t, fromPending)
			continue
		}
		if !canAfford(t) {
			return detClaim{kind: detClaimAdmissionFail, txIndex: t, incarnation: inc}
		}
		s.consumeExecutionCandidateLocked(t, fromPending)
		s.entries[t].slot.Store(packDetSlot(detStatusExecuting, inc, p))
		return detClaim{kind: detClaimExecute, txIndex: t, incarnation: inc}
	}

	// Nothing eligible below p: report pending-stamp state for the
	// executor's fast-forward / done decision.
	claim := detClaim{kind: detClaimNone}
	if m, ok := s.minPendingStamp(); ok {
		claim.hasPending = true
		claim.minPendingStamp = m
	} else {
		claim.drained = s.drainedLocked()
	}
	return claim
}

// absorbLocked applies every task-side rewind stamped below p to the
// claim-side sets. Each rewind is materialized exactly once: claim positions
// are non-decreasing, so a materialized operation never needs undoing.
func (s *detBlockSTMScheduler) absorbLocked(p uint64) {
	for _, r := range s.valRewinds.takeBelowLocked(p) {
		if r.point {
			// Point re-validation. Only indexes behind the frontier need
			// tracking: the frontier scan covers everything at or above
			// valBase when it arrives there.
			if r.idx < s.valBase {
				s.valPending.insert(r.idx)
			}
		} else if r.idx < s.valBase {
			// Sweep: revalidate the rewound index and everything above it.
			// Lowering the frontier re-covers the already-scanned segment;
			// pending entries now at or above the frontier are pruned in
			// batch at peek time. (An abort's sweep at txIndex+1 == txCount
			// is inert, as min(valBase, txCount) always was.)
			s.valBase = r.idx
		}
	}
	for _, r := range s.execRewinds.takeBelowLocked(p) {
		// Execution rewinds are always points (re-executions and wakes) and
		// always target already-issued indexes, i.e. idx < execBase.
		if r.idx < s.execBase {
			s.execPending.insert(r.idx)
		}
	}
}

// peekValidationCandidateLocked returns the next validation candidate,
// WITHOUT consuming it (the caller consumes only when the paper rule admits
// the claim; fromFrontier tells it how). Pending points below the frontier
// go first, smallest to largest; stale points — indexes that have visibly
// moved on since their enabling rewind was absorbed — are dropped eagerly
// (later rewinds re-cover them). A pending entry at or above the frontier
// means every remaining entry is too (the set is sorted), and the frontier
// scan covers those indexes when it reaches them, so the set is cleared in
// batch. The frontier scan advances valBase permanently past ineligible
// indexes, mirroring BlockSTM's validationIdx fetch-add skip, and the caller
// advances it past a consumed candidate — a claim never restarts an
// already-scanned segment.
func (s *detBlockSTMScheduler) peekValidationCandidateLocked(p uint64) (int, bool, bool) {
	for {
		v, ok := s.valPending.min()
		if !ok {
			break
		}
		if v >= s.valBase {
			s.valPending.items = s.valPending.items[:0]
			break
		}
		status, _ := s.effectiveStatusAt(p, v)
		if status != detStatusExecuted {
			s.valPending.remove(v)
			continue
		}
		return v, false, true
	}
	// The scan never needs to pass the fresh-execution frontier: an index
	// that has never been issued cannot be Executed, and the paper rule
	// rejects candidates at or above execBase anyway. This bound is what
	// keeps both the "no candidate" proof and a sweep's re-scan proportional
	// to the in-flight window (Executing/Blocked/aborted holes below
	// execBase), not the block size.
	for s.valBase < s.execBase {
		t := s.valBase
		status, _ := s.effectiveStatusAt(p, t)
		if status == detStatusExecuted {
			return t, true, true
		}
		s.valBase++
	}
	return 0, false, false
}

func (s *detBlockSTMScheduler) nextExecutionCandidateLocked() (int, bool, bool) {
	if t, ok := s.execPending.min(); ok {
		return t, true, true
	}
	if s.execBase < s.txCount {
		return s.execBase, false, true
	}
	return 0, false, false
}

func (s *detBlockSTMScheduler) consumeExecutionCandidateLocked(t int, fromPending bool) {
	if fromPending {
		s.execPending.remove(t)
	} else {
		s.execBase++
	}
}

func (s *detBlockSTMScheduler) minPendingStamp() (uint64, bool) {
	m1, ok1 := s.execRewinds.minStampLocked()
	m2, ok2 := s.valRewinds.minStampLocked()
	switch {
	case ok1 && ok2:
		if m2 < m1 {
			return m2, true
		}
		return m1, true
	case ok1:
		return m1, true
	case ok2:
		return m2, true
	default:
		return 0, false
	}
}

// drainedLocked reports whether no work can ever appear again from the
// claim-side view: both scan frontiers exhausted, no pending points, no
// unabsorbed rewinds (the caller established that via minPendingStamp), and
// every transaction's LIVE status is Executed — summarized by executedCount
// instead of an O(n) slot scan. The live counter read is the one
// deliberately unfiltered read in this scheduler; it is only meaningful once
// the executor has additionally established that every other worker is idle.
func (s *detBlockSTMScheduler) drainedLocked() bool {
	if s.execBase < s.txCount || s.valBase < s.txCount || !s.execPending.empty() || !s.valPending.empty() {
		return false
	}
	return s.executedCount.Load() == int64(s.txCount)
}

// ============================ Task-side transitions ============================

// finishExecutionPublish records a successful publication: slot to Executed,
// publish log append, dependent wakes, and the validation rewind (point when
// the incarnation wrote no new keys, sweep otherwise).
//
// Store order per publication: the caller has already published the MVCC
// entries (Record); this stores the stamped slot, then emits rewinds. Wakes
// store the dependent's stamped slot before its rewind for the same reason.
func (s *detBlockSTMScheduler) finishExecutionPublish(txIndex int, incarnation uint32, endGas uint64, didNotWriteNewKeys bool) {
	e := &s.entries[txIndex]

	e.mu.Lock()
	e.slot.Store(packDetSlot(detStatusExecuted, incarnation, endGas))
	e.publishLog = append(e.publishLog, endGas)
	deps := e.dependents
	e.dependents = nil
	e.mu.Unlock()
	s.executedCount.Add(1)

	for dep, registeredAtGas := range deps {
		wake := endGas
		if registeredAtGas > wake {
			wake = registeredAtGas
		}
		depEntry := &s.entries[dep]
		_, depInc, _ := unpackDetSlot(depEntry.slot.Load())
		depEntry.slot.Store(packDetSlot(detStatusReadyW, depInc, wake))
		if s.onWake != nil {
			s.onWake(dep, wake)
		}
		s.execRewinds.append(wake, dep, true)
	}

	s.valRewinds.append(endGas, txIndex, didNotWriteNewKeys)
}

// blockOnDependency handles an execution attempt of txIndex (claimed at
// cutoff attemptCutoff, ended at endGas) that read an estimate of blocker.
//
// The wake stamp is max(S, endGas) where S is the blocker's first publish at
// or above the attempt's cutoff — the publish the reader is actually waiting
// for (no publish can exist between the estimate it read and its cutoff).
// Whether the publish has already wall-happened (self-wake through the
// publish log) or not (registration; the blocker's publish path emits the
// wake) yields the same stamp, so the schedule cannot fork on the race. See
// the paper's Appendix B ("BlockSTM in Rota-BlockSTM").
func (s *detBlockSTMScheduler) blockOnDependency(txIndex int, blocker int, attemptCutoff uint64, endGas uint64) {
	if blocker >= txIndex {
		panic(fmt.Sprintf("det-block-stm: dependency cycle between tx %d and %d", txIndex, blocker))
	}
	if s.onBlocked != nil {
		s.onBlocked(txIndex, blocker)
	}
	e := &s.entries[txIndex]
	_, inc, _ := unpackDetSlot(e.slot.Load())
	nextInc := inc + 1
	if uint64(nextInc) > detSlotIncarnationMask {
		panic(fmt.Sprintf("det-block-stm: tx %d exceeded incarnation limit", txIndex))
	}
	// Blocked is stored before the registration handshake so the wake (which
	// can race in wall time) always overwrites a Blocked slot.
	e.slot.Store(packDetSlot(detStatusBlocked, nextInc, endGas))

	b := &s.entries[blocker]
	b.mu.Lock()
	published := uint64(0)
	found := false
	for _, stamp := range b.publishLog {
		if stamp >= attemptCutoff {
			published = stamp
			found = true
			break
		}
	}
	if found {
		b.mu.Unlock()
		wake := published
		if endGas > wake {
			wake = endGas
		}
		e.slot.Store(packDetSlot(detStatusReadyW, nextInc, wake))
		if s.onWake != nil {
			s.onWake(txIndex, wake)
		}
		s.execRewinds.append(wake, txIndex, true)
		return
	}
	if b.dependents == nil {
		b.dependents = make(map[int]uint64)
	}
	b.dependents[txIndex] = endGas
	b.mu.Unlock()
}

// tryAbort performs the validation-failure transition for (txIndex,
// expectedIncarnation) at the failing validation's cutoff. appendEstimates
// runs inside the entry's critical section so estimates are published
// exactly once and strictly before the ReadyA slot becomes visible (store
// order); concurrent validators of the same incarnation lose the race
// deterministically (the incarnation check fails).
//
// The caller emits the two cursor rewinds after a successful abort.
func (s *detBlockSTMScheduler) tryAbort(txIndex int, expectedIncarnation uint32, cutoff uint64, appendEstimates func()) bool {
	e := &s.entries[txIndex]
	e.mu.Lock()
	defer e.mu.Unlock()
	status, inc, _ := unpackDetSlot(e.slot.Load())
	if status != detStatusExecuted || inc != expectedIncarnation {
		return false
	}
	nextInc := inc + 1
	if uint64(nextInc) > detSlotIncarnationMask {
		panic(fmt.Sprintf("det-block-stm: tx %d exceeded incarnation limit", txIndex))
	}
	appendEstimates()
	e.slot.Store(packDetSlot(detStatusReadyA, nextInc, cutoff))
	s.executedCount.Add(-1)
	if s.onAbort != nil {
		s.onAbort(txIndex, expectedIncarnation, cutoff)
	}
	return true
}

// abortRewinds emits the failure rewinds: successors must revalidate past
// the estimates (sweep from txIndex+1) and the transaction itself becomes
// re-executable (point).
func (s *detBlockSTMScheduler) abortRewinds(txIndex int, cutoff uint64) {
	s.valRewinds.append(cutoff, txIndex+1, false)
	s.execRewinds.append(cutoff, txIndex, true)
}

// debugState renders the scheduler's view for stuck-state diagnostics.
func (s *detBlockSTMScheduler) debugState(p uint64) string {
	s.claimMu.Lock()
	defer s.claimMu.Unlock()
	out := fmt.Sprintf("p=%d execBase=%d execPending=%v valBase=%d valPending=%v executedCount=%d", p, s.execBase, s.execPending.items, s.valBase, s.valPending.items, s.executedCount.Load())
	dumpLog := func(name string, l *detRewindLog) {
		// Read-only under claimMu: the private heap plus a walk of the
		// not-yet-drained MPSC list.
		entries := append([]detCursorRewind(nil), l.heap...)
		for n := l.head.Load(); n != nil; n = n.next {
			entries = append(entries, n.e)
		}
		out += fmt.Sprintf(" %s=%v", name, entries)
	}
	dumpLog("execRewinds", &s.execRewinds)
	dumpLog("valRewinds", &s.valRewinds)
	for i := range s.entries {
		st, inc, stamp := unpackDetSlot(s.entries[i].slot.Load())
		s.entries[i].mu.Lock()
		deps := len(s.entries[i].dependents)
		logN := len(s.entries[i].publishLog)
		s.entries[i].mu.Unlock()
		out += fmt.Sprintf(" tx%d=(st%d,inc%d,@%d,deps%d,pub%d)", i, st, inc, stamp, deps, logN)
	}
	return out
}
