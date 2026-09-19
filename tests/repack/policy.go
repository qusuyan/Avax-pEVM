package repack

import (
	"fmt"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
)

type PushResult struct {
	EmittedBlock      *PackedBlock
	EmittedSchedule   *blockexecutor.Schedule
	CandidateIncluded bool
}

// Policy incrementally assigns observed source transactions to emitted packed blocks.
//
// Policies that do not produce a deterministic-executor schedule return nil for
// the schedule slot in both PushResult and ForceEmitCurrent; downstream
// consumers treat a nil schedule as "use the executor's algorithmic scheduling".
type Policy interface {
	Name() string
	PushCandidate(candidate Candidate) (PushResult, error)
	ForceEmitCurrent() (*PackedBlock, *blockexecutor.Schedule, error)
	GasLimit() uint64
	NumWorkers() uint64
}

// PendingBeforeEmitFiller is an optional Policy extension. A policy that
// implements it opts into two behaviors, both gated by a type assertion so a
// policy that does not implement it is unaffected:
//
//   - The builder re-offers every already-deferred (pending) candidate through
//     RetryPushCandidate instead of PushCandidate. A pending candidate was
//     deferred once on first observation, so a retry is the right place to relax
//     the policy's first-pass admission rule (e.g. very_bad admits a RAW-clean
//     candidate on retry that it would defer on first pass).
//   - Before a force-emit, the builder runs a pending-fill pass against the
//     still-open current block (see TxnBatchBuilder.replayPendingOneBlock for
//     the max-age boundary, drainFiller for Finish, and perBatchEmission.endBatch),
//     so set-aside transactions can top off spare capacity instead of the partial
//     block being sealed first.
//
// The two are folded into one interface because the fill pass is meaningless
// without a retry entry point.
//
// RetryPushCandidate is also the entry point for filler transactions
// (TxnBatchBuilder.fillFromSource): candidates that were never deferred, offered
// to a block that is about to be force-emitted. They are offered through it
// alone, with no first-pass attempt, since a first-pass rule like very_bad's
// would decline the low-conflict fillers.
type PendingBeforeEmitFiller interface {
	RetryPushCandidate(candidate Candidate) (PushResult, error)
}

// NormalizeConstraints fills in default packing limits and validates required ones.
func NormalizeConstraints(c Constraints) (Constraints, error) {
	if c.GasLimit == 0 {
		return c, fmt.Errorf("block gas limit must be non-zero")
	}
	if c.Workers <= 0 {
		c.Workers = 1
	}
	if c.LookaheadBatches == 0 {
		c.LookaheadBatches = 1
	}
	return c, nil
}
