package repack

import (
	"sort"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
)

// schedule_common.go holds the deterministic-schedule / validation primitives
// shared by BOTH schedule-emitting policies — ConflictAwarePolicy and
// CrossWorkerTunablePolicy — plus the builder. Anything used by only one policy
// family lives with that policy (the cross-worker interval primitives are in
// cross_worker_tunable_helpers.go).

// validationGasPerTx is the per-tx scheduler gas charged to validation. Under
// the no-re-execution and zero-commit-gas assumptions documented in
// `doc/done/cross_worker_conflict_policy_design.md`, every validation task on
// every worker advances worker top-level gas by exactly this much: the
// prebuilt-schedule executor charges all but the last gas of it as the task
// starts and the last gas (the `+1` boundary bump after commitTx, with
// EstimateCommitGas() == 0) once the writes are committed, so that they are
// visible from V.startGas + validationGasPerTx on. The schedules say so in
// blockexecutor.Schedule.ValidationGas; see scheduleFromBlock.
//
// It is a variable only for the package's tests, most of which lay out
// schedules by hand for 1-gas validate tasks (see TestMain).
var validationGasPerTx = blockexecutor.ValidationClockGas

// afterValidation is the lowest gas at which a task that must come after a
// transaction's validate task, which starts at gas v, is placed: one gas past
// the end of the validate task, as when validate tasks took 1 gas and the
// floor was v+2. Its writes are visible from v + validationGasPerTx, and a
// validate task placed there would collide with it under Rule 3 when on a
// lower worker; one more gas clears both.
func afterValidation(v uint64) uint64 {
	return v + validationGasPerTx + 1
}

// resolveValCollisions bumps a proposed V start gas upward until it does not
// collide with any prior V under the prebuilt-schedule executor's Rule 3 runtime
// check. The check requires that for every pair of V positions, the
// earlier-in-sort V's commit completion position (= V.startGas +
// validationGasPerTx in the gas field, same workerID) does not exceed the later
// V's scheduled position under packed `(gas, workerID)` order: V tasks may not
// overlap, and may only touch when the later one is on the same or a higher
// worker. `placed` is kept sorted ascending by Validate.StartGas, so a binary
// search lands on the first prior that could collide and a single forward walk
// handles all bumps: a bump moves the proposal past the prior that caused it,
// and the priors before that one end no later than it starts.
func resolveValCollisions(placed []PackedTx, proposed uint64, workerID int) uint64 {
	width := validationGasPerTx
	var lowerBound uint64
	if proposed > width {
		lowerBound = proposed - width
	}
	i := sort.Search(len(placed), func(i int) bool {
		return placed[i].Validate.StartGas >= lowerBound
	})
	for ; i < len(placed); i++ {
		prior := &placed[i].Validate
		if prior.StartGas > proposed+width {
			break
		}
		var collides bool
		switch {
		case prior.StartGas == proposed:
			// Whichever is first in packed order commits after the other starts.
			proposed = prior.StartGas + width + 1
			continue
		case prior.StartGas < proposed:
			// The prior commits at (prior.StartGas+width, prior.WorkerID).
			collides = proposed < prior.StartGas+width ||
				(proposed == prior.StartGas+width && workerID < prior.WorkerID)
		default:
			// The proposal commits at (proposed+width, workerID).
			collides = prior.StartGas < proposed+width ||
				(prior.StartGas == proposed+width && workerID > prior.WorkerID)
		}
		if collides {
			// Start where the prior commits, one gas later if on a lower worker.
			proposed = prior.StartGas + width
			if workerID < prior.WorkerID {
				proposed++
			}
		}
	}
	return proposed
}

// scheduleFromBlock materialises the prebuilt-executor Schedule from a packed
// block's per-tx Execute/Validate placements (in the block's already-sorted
// commit order).
func scheduleFromBlock(block *PackedBlock) *blockexecutor.Schedule {
	tasks := make([]blockexecutor.TxPlacement, len(block.Txs))
	for i, tx := range block.Txs {
		tasks[i] = blockexecutor.TxPlacement{
			Execute: blockexecutor.TaskSlot{
				Gas:      tx.Execute.StartGas,
				WorkerID: tx.Execute.WorkerID,
			},
			Validate: blockexecutor.TaskSlot{
				Gas:      tx.Validate.StartGas,
				WorkerID: tx.Validate.WorkerID,
			},
		}
	}
	return &blockexecutor.Schedule{Txs: tasks, ValidationGas: validationGasPerTx}
}
