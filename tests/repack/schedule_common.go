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
// every worker advances worker top-level gas by exactly this much (the `+1`
// boundary bump after commitTx, with EstimateCommitGas() == 0).
const validationGasPerTx uint64 = 1

// resolveValCollisions bumps a proposed V start gas upward until it does not
// collide with any prior V under the prebuilt-schedule executor's Rule 3 runtime
// check. The check requires that for every pair of V positions, the
// earlier-in-sort V's commit completion position (= V.startGas + 1 in the gas
// field, same workerID) does not exceed the later V's scheduled position under
// packed `(gas, workerID)` order. `placed` is kept sorted ascending by
// Validate.StartGas, so a binary search lands on the first prior that could
// collide and a single forward walk handles all bumps.
func resolveValCollisions(placed []PackedTx, proposed uint64, workerID int) uint64 {
	lowerBound := proposed
	if proposed > 0 {
		lowerBound = proposed - 1
	}
	i := sort.Search(len(placed), func(i int) bool {
		return placed[i].Validate.StartGas >= lowerBound
	})
	for ; i < len(placed); i++ {
		prior := &placed[i].Validate
		if prior.StartGas > proposed+1 {
			break
		}
		switch {
		case prior.StartGas == proposed:
			proposed = prior.StartGas + 2
		case prior.StartGas+1 == proposed && workerID < prior.WorkerID:
			proposed = prior.StartGas + 2
		case prior.StartGas == proposed+1 && workerID > prior.WorkerID:
			proposed = prior.StartGas + 1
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
	return &blockexecutor.Schedule{Txs: tasks}
}
