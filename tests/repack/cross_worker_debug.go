package repack

import "github.com/ava-labs/libevm/common"

// cross_worker_debug.go is the observability side-channel for the cross-worker
// premature-seal investigation. The policy invokes an optional, nil-by-default
// hook at every deferral and at every natural seal, exposing the internal state
// that decides them (floors, per-queue frontiers, mark-full state). Production
// behavior is unchanged when no hook is set; snapshots are only taken when one
// is.

// CrossWorkerDebugKind labels what a debug event records.
type CrossWorkerDebugKind int

const (
	// CWDebugDefer is a candidate the policy did not include in the current
	// block (any deferral path; Reason says which).
	CWDebugDefer CrossWorkerDebugKind = iota
	// CWDebugSeal is a natural block seal: the candidate's no-fit marked the
	// last open queue full and the policy flushed the block. The candidate
	// itself is NOT in the flushed block (it retries from pending).
	CWDebugSeal
)

// Deferral / seal reasons reported in CrossWorkerDebugEvent.Reason.
const (
	// CWReasonOrder is the emit-trigger probe's ordering gate (ProbeTaint).
	CWReasonOrder = "order"
	// CWReasonOversized is Knob C2's oversized-singleton deferral.
	CWReasonOversized = "oversized"
	// CWReasonGap is Knob C1's idle-gap deferral.
	CWReasonGap = "gap"
	// CWReasonNoFitExec means chooseExecWorker found no worker that can host the
	// execution reservation at or above execFloor.
	CWReasonNoFitExec = "nofit-exec"
	// CWReasonStrand means the rules allow an execution placement at or above
	// execFloor, but the stranded-gap guard declined every one of them
	// (CrossWorkerTunableConfig.StrandedGasTolerance).
	CWReasonStrand = "strand"
	// CWReasonNoFitVal means the execution slot was found but chooseValWorker
	// found no worker for the validation task at or above validateFloor.
	CWReasonNoFitVal = "nofit-val"
)

// CrossWorkerDebugEvent is one deferral or seal decision, with the state that
// produced it.
type CrossWorkerDebugEvent struct {
	Kind   CrossWorkerDebugKind
	Reason string

	// Candidate identity and packing inputs.
	Seq        uint64
	Sender     common.Address
	TxGasLimit uint64 // tx.Gas(): the worst-case reservation findGap enforces
	SchedGas   uint64 // Metadata.EffectiveGas: the transaction's clock gas and deferred gas together
	// DeferredGas is the part of SchedGas that takes no room on the worker's
	// clock: the task's footprint there is SchedGas - DeferredGas.
	DeferredGas uint64

	// Conflict floors computed for this candidate (0 = unconstrained).
	ExecFloor     uint64
	ValidateFloor uint64

	// QueueGasLimit is the effective per-worker budget used for this candidate
	// (constraints.GasLimit, or the widened oversized-singleton budget).
	QueueGasLimit uint64

	// QueueMaxEnd is each worker's frontier (maxEnd) at event time.
	QueueMaxEnd []uint64
	// FullBefore / FullAfter count queues marked full before and after this
	// candidate's markFullForCandidate pass (only meaningful for the no-fit
	// paths; a seal is FullAfter == len(QueueMaxEnd)).
	FullBefore int
	FullAfter  int

	// PlacedTxs is the number of transactions already placed in the current
	// block when the event fired.
	PlacedTxs int
}

// SetDebugHook installs fn as the policy's debug observer (nil disables). The
// hook is invoked synchronously from PushCandidate paths; it must not call back
// into the policy.
func (p *CrossWorkerTunablePolicy) SetDebugHook(fn func(CrossWorkerDebugEvent)) {
	p.debug = fn
}

// debugQueueSnapshot captures each worker's frontier for a debug event.
func (p *CrossWorkerTunablePolicy) debugQueueSnapshot() []uint64 {
	out := make([]uint64, len(p.queues))
	for i := range p.queues {
		out[i] = p.queues[i].maxEnd()
	}
	return out
}

// debugCountFull counts queues currently marked full.
func (p *CrossWorkerTunablePolicy) debugCountFull() int {
	n := 0
	for i := range p.queues {
		if p.queues[i].isFull {
			n++
		}
	}
	return n
}

// debugDefer emits a deferral event for the non-no-fit deferral paths (order
// gate, oversized, gap), which never touch mark-full state.
func (p *CrossWorkerTunablePolicy) debugDefer(candidate Candidate, reason string, execFloor, validateFloor, queueGasLimit uint64) {
	if p.debug == nil {
		return
	}
	full := p.debugCountFull()
	p.debug(CrossWorkerDebugEvent{
		Kind:          CWDebugDefer,
		Reason:        reason,
		Seq:           candidate.Sequence,
		Sender:        candidate.Sender,
		TxGasLimit:    candidate.Tx.Gas(),
		SchedGas:      candidate.Metadata.EffectiveGas(candidate.Tx.Gas()),
		DeferredGas:   candidate.Metadata.EffectiveDeferredGas(),
		ExecFloor:     execFloor,
		ValidateFloor: validateFloor,
		QueueGasLimit: queueGasLimit,
		QueueMaxEnd:   p.debugQueueSnapshot(),
		FullBefore:    full,
		FullAfter:     full,
		PlacedTxs:     len(p.placed),
	})
}
